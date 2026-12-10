# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""What a mapped or swept chain is expected to do, and how far it has got.

As a chain opens, the run already knows from the cache listing and the span
index which of its instances have work. :class:`ChainForecast` turns that into
the ``chain_started`` event, then keeps the tally that each
``instance_finished`` event reports. The forecast is provisional: the tally
follows what the instances really did.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from typing import TYPE_CHECKING, Any

from aa_recipe_manager.executor.engine.tasks import (
    file_name,
    instance_label,
    predict_members,
)

if TYPE_CHECKING:
    from aa_recipe_manager.executor.engine.tasks import (
        ChainInstanceTask,
        TaskResult,
    )

#: Times before and after any data, for :func:`can_narrow`.
_FAR_TIMES = ("1700-01-01T00:00:00", "2200-01-01T00:00:00")


def can_narrow(precheck: Callable[..., Any], kwargs: Mapping[str, Any]) -> bool:
    """Whether a span precheck can ever rule an instance out with these params.

    A window op given no window, or one that must not come up empty, keeps
    every instance: its precheck rules out neither data long before any real
    data nor data long after.
    """
    for moment in _FAR_TIMES:
        spans = defaultdict(lambda moment=moment: [moment, moment])
        if precheck(spans, **kwargs) is True:
            return True
    return False


class ChainForecast:
    """The forecast and the running tally of one chain.

    Attributes:
        started: The fields of the chain's ``chain_started`` event.
        idle: Instances expected to compute and load nothing.
        computing: Members expected to compute for some instance.
    """

    def __init__(
        self,
        *,
        head: str,
        tasks: Sequence[ChainInstanceTask],
        dag: Any,
        tiers: Sequence[Mapping[str, str]],
        readable: bool,
        force_steps: frozenset[str],
        narrowing: str | None,
        checked: AbstractSet[int],
        workers: int,
    ) -> None:
        """Forecast a chain.

        Args:
            head: The chain's name in events, its unit's first member.
            tasks: The chain's tasks, after the cache listing and the span
                index. At least one.
            dag: The pipeline DAG.
            tiers: For each task, the members whose entry the cache lists and
                the tier a read finds it in.
            readable: Whether the run may read the cache.
            force_steps: Members computed whatever the cache holds.
            narrowing: The member that can leave instances out by their time
                span, or None.
            checked: Instances whose recorded span that member was asked about.
            workers: How many instances can run at once.
        """
        member_ids = tasks[0].member_ids
        counts: dict[str, dict[str, Any]] = {
            mid: {"compute": 0, "cached": 0, "empty": 0, "skipped": 0, "tier": None}
            for mid in member_ids
        }
        served: dict[str, set[str]] = {mid: set() for mid in member_ids}
        # Unfinished instances expected to have work, and those the narrowing
        # member has still to check.
        self._work: set[int] = set()
        self._unchecked: set[int] = set()
        # Instances the narrowing member is known to leave out.
        self._left_out: set[int] = set()
        self.idle: set[int] = set()
        undecided = False
        # Thousands of instances share a few patterns of cache state.
        patterns: dict[Any, dict[str, str]] = {}
        for task, listed in zip(tasks, tiers):
            pattern = (
                task.prefiltered,
                frozenset(task.held_empty),
                task.maybe_cached,
            )
            outcomes = patterns.get(pattern)
            if outcomes is None:
                outcomes = patterns[pattern] = predict_members(
                    task, dag, readable=readable, force_steps=force_steps
                )
            for mid, outcome in outcomes.items():
                counts[mid][outcome] += 1
                if outcome == "cached":
                    served[mid].add(listed[mid])
            index = task.instance_index
            if "compute" in outcomes.values():
                self._work.add(index)
            elif "cached" not in outcomes.values():
                self.idle.add(index)
            if narrowing is None:
                continue
            if narrowing in task.prefiltered or narrowing in task.held_empty:
                self._left_out.add(index)
            elif index not in checked:
                if outcomes[narrowing] == "compute":
                    self._unchecked.add(index)
                else:
                    # Skipped, or a saved result nothing has opened: an old
                    # entry of nulls looks the same as one with data.
                    undecided = True
        for mid, tiers_read in served.items():
            if len(tiers_read) == 1:
                counts[mid]["tier"] = next(iter(tiers_read))
        # How many instances have data is not known when the member skips some
        # without a verdict and has none left to check.
        known = narrowing is not None and (bool(self._unchecked) or not undecided)

        self._narrowing = narrowing
        self._checked = checked
        self._workers = workers
        self._done = 0
        self._work_done = 0
        self._work_seconds = 0.0
        self._with_data = 0
        self.started: dict[str, Any] = {
            "step": head,
            "chain": list(member_ids),
            "instances": len(tasks),
            "unit": _instance_unit(tasks[0]),
            "work": len(self._work),
            "narrowed_by": {
                "step": narrowing,
                "empty": len(self._left_out),
                "unchecked": len(self._unchecked),
            }
            if known
            else None,
            "members": counts,
        }

        self.computing = frozenset(m for m, n in counts.items() if n["compute"])

    def unused(self, step_id: str) -> bool:
        """Whether no instance was expected to compute, load or hold the member."""
        counts = self.started["members"][step_id]
        return not (counts["compute"] or counts["cached"] or counts["empty"])

    def settled(self, step_id: str) -> bool:
        """Whether the member was expected to compute nothing."""
        return self.started["members"][step_id]["compute"] == 0

    def finish(
        self, task: ChainInstanceTask, result: TaskResult, seconds: float
    ) -> dict[str, Any]:
        """Count one finished instance.

        Args:
            task: The instance's task.
            result: What its worker returned.
            seconds: The time its members took.

        Returns:
            The fields the tally adds to its ``instance_finished`` event.
        """
        index = task.instance_index
        work = any(m.disposition == "computed" and not m.empty for m in result.members)
        self._work.discard(index)
        self._unchecked.discard(index)
        self._done += 1
        if work:
            self._work_done += 1
            self._work_seconds += seconds
        if self._has_data(index, result):
            self._with_data += 1
        return {
            "unit": self.started["unit"],
            "label": instance_label(task.item, task.combo),
            "work": work,
            "empty": [m.step_id for m in result.members if m.empty],
            "progress": {
                "done": self._done,
                "work_done": self._work_done,
                "work": self._work_done + len(self._work),
                "unchecked": len(self._unchecked),
                "with_data": None if self._narrowing is None else self._with_data,
                "eta_seconds": self._eta(),
            },
        }

    def _has_data(self, index: int, result: TaskResult) -> bool:
        """Whether the narrowing member kept a finished instance."""
        if self._narrowing is None or index in self._left_out:
            return False
        member = next(m for m in result.members if m.step_id == self._narrowing)
        if member.disposition == "skipped":
            return index in self._checked
        return not member.empty

    def _eta(self) -> float | None:
        """Seconds of work left, or None when it cannot be told yet."""
        remaining = len(self._work)
        if not self._work_done or self._unchecked:
            return None
        if not remaining:
            return 0.0
        mean = self._work_seconds / self._work_done
        return round(remaining * mean / min(self._workers, remaining), 1)


def _instance_unit(task: ChainInstanceTask) -> str:
    """``file`` for a chain over a list of files, else ``item``.

    A swept chain runs a file once for each combination, so its instances are
    items.
    """
    return "file" if task.combo is None and file_name(task.item) else "item"
