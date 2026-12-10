# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""Picklable units of work and the worker functions that run them.

A *task* is the atom a :class:`~aa_recipe_manager.executor.engine.backends.
base.SchedulerBackend` schedules. There are two kinds:

* :class:`StepTask` — one non-mapped data step.
* :class:`ChainInstanceTask` — one instance of a mapped/swept chain (every
  member run in order for a single fan-out element), so all of an instance's
  intermediates stay on one worker.

Everything a task needs to run travels with it: a :class:`TaskClosure` of the
upstream values its members read (as a lazy :class:`CheckpointRef` when the
value is already in the cache, else a by-value :class:`ValueRef`), plus a
:class:`~aa_recipe_manager.executor.engine.context.WorkerContext`. The worker
functions are module-level so a process backend can pickle them; an in-process
backend calls them directly and the refs simply hold live objects.
"""

from __future__ import annotations

import io
import json
import os
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from aa_recipe_manager.exceptions import (
    PipelineExecutionError,
    UpstreamNotCachedError,
)
from aa_recipe_manager.executor.engine.logcapture import capture_output
from aa_recipe_manager.executor.engine.step import execute_step
from aa_recipe_manager.executor.invocation import RuntimeContext, _ElementContext
from aa_recipe_manager.executor.refs import CheckpointRef, ValueRef
from aa_recipe_manager.executor.runtime_context import (
    ChainInstance,
    execution_context,
)
from aa_recipe_manager.executor.disposal import dispose_step_outputs
from aa_recipe_manager.executor.spans import dataset_coord_spans
from aa_recipe_manager.parallel import (
    derive_instance_hash,
    instance_discriminator,
)

if TYPE_CHECKING:
    from aa_recipe_manager.executor.engine.context import WorkerContext
    from aa_recipe_manager.executor.tiered import CheckpointStore

__all__ = [
    "CheckpointRef",
    "ValueRef",
    "TaskClosure",
    "StepTask",
    "ChainInstanceTask",
    "MemberResult",
    "TaskResult",
]


# ---------------------------------------------------------------------------
# Upstream value references (the data plane)
# ---------------------------------------------------------------------------
#
# CheckpointRef / ValueRef live in executor/refs.py (re-exported here for
# backward compatibility with existing import sites) so that module can be
# imported by both this module and executor/invocation.py without a cycle.


@dataclass
class TaskClosure:
    """The out-of-chain upstream outputs a task's members read.

    ``refs`` maps ``(step_id, output_name)`` to the ref that resolves it. Built
    on the client from the live runtime and the store; rebuilt into a
    :class:`RuntimeContext` inside the worker by :meth:`materialize`.
    """

    refs: dict[tuple[str, str], CheckpointRef | ValueRef] = field(
        default_factory=dict
    )

    def value_ref_steps(self) -> list[str]:
        """Step ids still carried by value (a process backend must reject these
        when the value is not a small builtin)."""
        return sorted(
            {ref.step_id for ref in self.refs.values() if isinstance(ref, ValueRef)}
        )

    def heavy_value_ref_steps(self) -> list[str]:
        """Upstream steps whose by-value payload cannot cross a process boundary.

        A small JSON-native value (a path string, a params dict) pickles
        cheaply and is allowed; anything else (an ``xarray`` Dataset, an
        ``EchoData``) must instead reach the worker as a checkpoint reference,
        so a process backend rejects the task and names the offending step.
        """
        from aa_recipe_manager.parallel import _UNSERIALIZABLE, _json_native

        heavy: set[str] = set()
        for ref in self.refs.values():
            if isinstance(ref, ValueRef) and _json_native(ref.value) is _UNSERIALIZABLE:
                heavy.add(ref.step_id)
        return sorted(heavy)

    def materialize(
        self, store: CheckpointStore | None
    ) -> RuntimeContext:
        """Rebuild a :class:`RuntimeContext` holding every upstream this task
        reads.

        ``ValueRef`` entries are unwrapped at once. A ``CheckpointRef`` loads
        from ``store`` on its first read and is then kept, so an instance that
        never reads an upstream, such as one a span precheck already decided,
        never opens it.
        """
        runtime = _ClosureRuntime(store)
        slots: dict[str, dict[str, Any]] = {}
        for (step_id, output_name), ref in self.refs.items():
            bucket = slots.setdefault(step_id, {})
            bucket[output_name] = (
                ref.value if isinstance(ref, ValueRef) else ref
            )
        for step_id, bucket in slots.items():
            runtime.record(step_id, bucket)
        return runtime


class _ClosureRuntime(RuntimeContext):
    """A task's upstream values, loading each checkpoint ref once, on first read."""

    def get(self, step_id: str, output_name: str) -> Any:
        value = super().get(step_id, output_name)
        self._data[step_id][output_name] = value
        return value

    def step_outputs(self, step_id: str) -> dict[str, Any]:
        outputs = super().step_outputs(step_id)
        if step_id in self._data:
            self._data[step_id].update(outputs)
        return outputs


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StepTask:
    """One non-mapped data step, scheduled as a single unit."""

    step_id: str
    closure: TaskClosure
    checkpoint: bool
    write_token: str | None = None
    #: The run's raw input file list (RawInputsRecord dumped to a dict), stamped
    #: onto this step's checkpoint sidecar. ``None`` until the reader resolves it.
    raw_inputs: dict[str, Any] | None = None


@dataclass(frozen=True)
class ChainInstanceTask:
    """One instance of a mapped/swept chain (all members, one element)."""

    member_ids: tuple[str, ...]
    instance_index: int
    item: Any
    combo: dict[str, Any] | None
    has_item: bool
    closure: TaskClosure
    #: Member step ids whose per-instance output should be checkpointed.
    checkpoint_members: frozenset[str] = frozenset()
    write_token: str | None = None
    #: The run's raw input file list (see :class:`StepTask`).
    raw_inputs: dict[str, Any] | None = None
    #: Members whose instance key the client found in a listing of the cache,
    #: so only these are probed. ``None`` when nothing was listed: every
    #: readable member is probed.
    maybe_cached: frozenset[str] | None = None
    #: Members a step outside the chain that runs this run reads (see
    #: :func:`running_readers`). ``None`` counts every outside reader.
    read_outside: frozenset[str] | None = None
    #: Members the client's span precheck found empty for this instance. Each
    #: reports None outputs without running or reading its input, as a member
    #: after an empty one does.
    prefiltered: frozenset[str] = frozenset()
    #: Members whose time span is reported when a cache hit loads their value,
    #: so the client can record it in the span index. A member that saves its
    #: result reports its span regardless.
    report_spans: frozenset[str] = frozenset()
    #: Members the empty instance index of a read tier records as empty for
    #: this instance, with that tier (see ``executor/empties.py``). Each is a
    #: cache hit whose outputs are None, taken without reading the store.
    held_empty: Mapping[str, str] = field(default_factory=dict)
    #: Saved members with no entry listed at this instance's address. An empty
    #: result of one is recorded in the empty instance index, not saved.
    unlisted: frozenset[str] = frozenset()
    #: The chain's name in run events, its unit's first member. That member
    #: may be pruned and so absent from ``member_ids``.
    chain: str | None = None


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------


@dataclass
class MemberResult:
    """Per-(member, instance) outcome returned to the client.

    Carries references, not large values: when ``checkpointed`` the client
    reloads the output from the store (lazy); otherwise ``inline_outputs`` holds
    the by-value result.
    """

    step_id: str
    disposition: str
    tier: str | None
    elapsed: float
    artifacts: list[str]
    checkpointed: bool
    instance_hash: str | None = None
    inline_outputs: dict[str, Any] | None = None
    #: Seconds of ``elapsed`` spent writing the checkpoint rather than computing.
    #: Against a bucket this is often most of a step's time — without the split,
    #: "slow step" and "slow upload" are indistinguishable.
    save_seconds: float = 0.0
    #: First and last value of each time dimension of this instance's Dataset
    #: outputs, ``{output: {dim: [first, last]}}``, for the span index.
    coord_spans: dict[str, Any] | None = None
    #: The instance holds nothing and is kept in the empty instance index, not
    #: as an entry: recorded by this run (``computed``) or before (``hit``).
    recorded_empty: bool = False
    #: Every output is None: the member had nothing to work on, or its op
    #: found nothing. False for a skipped member, and for a hit whose entry
    #: was not opened.
    empty: bool = False


@dataclass
class TaskResult:
    """What a worker returns for one task.

    A :class:`StepTask` yields exactly one :class:`MemberResult`; a
    :class:`ChainInstanceTask` yields one per member (for its single instance).
    ``log_text`` is the task's captured stdout/stderr, written to the run log by
    the client so concurrent tasks never scribble over a shared stream.
    """

    members: list[MemberResult]
    log_text: str = ""
    #: Scratch paths this instance's disposal removed. Reported on the chain's
    #: completion line: disposal that silently does nothing looks exactly like
    #: disposal that is working, so the count has to be visible.
    disposed: int = 0
    #: True when the task's output was already sent live as log events, which
    #: is the case for a task run in a thread of the client's process.
    streamed: bool = False


# ---------------------------------------------------------------------------
# Worker functions (module-level so a process backend can pickle them)
# ---------------------------------------------------------------------------


def _task_temp_dir(wctx: WorkerContext, discriminator: str) -> str | None:
    """Give each task its own scratch subdir so concurrent steps never collide.

    Returns a string path/URL (``exe_temp/<discriminator>``) or ``None`` when
    the run has no scratch dir.
    """
    if wctx.temp_dir is None:
        return None
    sep = "/" if "://" in wctx.temp_dir or "/" in wctx.temp_dir else "\\"
    base = wctx.temp_dir.rstrip("/\\")
    return f"{base}{sep}{discriminator}"


#: Attribute holding a failed task's captured stdout, read by the runner.
TASK_LOG_ATTR = "aa_task_log"
#: Attribute saying a failed task's output was already sent live.
TASK_STREAMED_ATTR = "aa_task_streamed"
#: Attributes naming the step, instance and fan out item an error came from.
TASK_STEP_ATTR = "aa_task_step"
TASK_INSTANCE_ATTR = "aa_task_instance"
TASK_ITEM_ATTR = "aa_task_item"


def attribute_error(
    exc: BaseException,
    step_id: str,
    instance: int | None = None,
    item: Any = None,
) -> None:
    """Record on ``exc`` the step, and instance, that raised it.

    An error raised while saving a checkpoint, or by a library inside a chain
    member, does not say which member it came from; without this the runner
    could only blame the chain's first member. The innermost record wins.
    """
    if getattr(exc, TASK_STEP_ATTR, None) is not None:
        return
    if not isinstance(item, (str, int, float)) or isinstance(item, bool):
        item = None
    try:
        setattr(exc, TASK_STEP_ATTR, step_id)
        setattr(exc, TASK_INSTANCE_ATTR, instance)
        setattr(exc, TASK_ITEM_ATTR, item)
    except AttributeError:  # an exception type using __slots__
        pass

#: Live log taps of the runs in this process, by run id. A task running in a
#: thread of the client process finds its run's tap here; a worker process
#: finds nothing and its output travels back with the task result. A registry
#: rather than a WorkerContext field, because Dask pickles the context even
#: for a thread worker.
_LIVE_LOG_TAPS: dict[str, Any] = {}


def register_log_tap(run_id: str, tap: Any) -> None:
    """Make ``tap`` the live log tap of the run ``run_id`` in this process."""
    _LIVE_LOG_TAPS[run_id] = tap


def unregister_log_tap(run_id: str) -> None:
    """Forget the live log tap of the run ``run_id``."""
    _LIVE_LOG_TAPS.pop(run_id, None)


def _live_log_tap(wctx: WorkerContext) -> Any:
    return _LIVE_LOG_TAPS.get(wctx.run_id)


def attach_task_log(exc: BaseException, text: str, streamed: bool = False) -> None:
    """Stash a failed task's captured output on the exception it raised.

    A task hands back its :class:`TaskResult` (and with it ``log_text``) only on
    success, so the output of the step that actually failed would otherwise be
    dropped -- exactly the output needed to tell how far it got.
    """
    if not text or getattr(exc, TASK_LOG_ATTR, None):
        return
    try:
        setattr(exc, TASK_LOG_ATTR, text)
        setattr(exc, TASK_STREAMED_ATTR, streamed)
    except AttributeError:  # an exception type using __slots__
        pass


def run_step_task(task: StepTask, wctx: WorkerContext) -> TaskResult:
    """Execute one non-mapped data step inside a worker."""
    node = wctx.dag.nodes[task.step_id]
    store = wctx.open_store()
    runtime = task.closure.materialize(store)
    tap = _live_log_tap(wctx)

    log_buffer = io.StringIO()
    artifact_paths: list[str] = []
    start = time.perf_counter()
    checkpointed = False
    tier: str | None = None
    save_seconds = 0.0
    # store.save runs inside the same execution_context as the op itself (not
    # just execute_step) so a remote checkpoint's staged-upload scratch space
    # (checkpoint.py's _stage_parent_dir) sees this task's own temp_dir rather
    # than silently falling back to the system default -- get_execution_context()
    # returns the zero-value context once this `with` exits.
    try:
        with execution_context(
            mode="direct",
            user_cache_dir=wctx.user_cache_dir,
            step_id=task.step_id,
            artifacts_dir=wctx.outputs_dir,
            temp_dir=_task_temp_dir(wctx, task.step_id),
            storage_options=wctx.storage_options,
            artifact_sink=artifact_paths,
        ), capture_output(log_buffer, tap=tap):
            outputs = execute_step(node, runtime, wctx.pipeline_inputs)

            if task.checkpoint and store is not None and outputs:
                save_start = time.perf_counter()
                store.save(
                    task.step_id,
                    outputs,
                    artifacts=artifact_paths,
                    write_token=task.write_token,
                    raw_inputs=task.raw_inputs,
                )
                save_seconds = time.perf_counter() - save_start
                checkpointed = True
                tier = store.write_tier
    except BaseException as exc:
        attribute_error(exc, task.step_id)
        attach_task_log(exc, log_buffer.getvalue(), tap is not None)
        raise
    elapsed = time.perf_counter() - start
    return TaskResult(
        members=[
            MemberResult(
                step_id=task.step_id,
                disposition="computed",
                tier=tier,
                elapsed=elapsed,
                artifacts=artifact_paths,
                checkpointed=checkpointed,
                inline_outputs=None if checkpointed else outputs,
                save_seconds=save_seconds,
            )
        ],
        log_text=log_buffer.getvalue(),
        streamed=tap is not None,
    )


def run_chain_instance(task: ChainInstanceTask, wctx: WorkerContext) -> TaskResult:
    """Execute one instance of a mapped/swept chain inside a worker.

    Ports the per-instance inner loop of the sequential ``_run_mapped_chain``:
    an :class:`_ElementContext` isolates within-chain references to this element,
    each member is checkpointed at its own instance hash, and a cached instance
    is reused rather than recomputed.
    """
    store = wctx.open_store()
    parent = task.closure.materialize(store)
    elem_ctx = _ElementContext(parent, item=task.item)

    log_buffer = io.StringIO()
    members: list[MemberResult] = []
    disposed = 0
    streamed = _live_log_tap(wctx) is not None
    try:
        _run_chain_members(task, wctx, store, elem_ctx, log_buffer, members)
    except BaseException as exc:
        attach_task_log(exc, log_buffer.getvalue(), streamed)
        raise
    finally:
        # Per instance, not per chain: _finalize_chain only runs once every
        # instance is done, so disposing there would hold every downloaded file
        # for the length of the fan-out, which is the thing this exists to
        # avoid. Runs on the failure path too, so a crashed instance does not
        # strand its scratch.
        disposed = _dispose_instance(task, wctx, elem_ctx, log_buffer)
    return TaskResult(
        members=members,
        log_text=log_buffer.getvalue(),
        disposed=disposed,
        streamed=streamed,
    )


def _dispose_instance(
    task: ChainInstanceTask,
    wctx: WorkerContext,
    elem_ctx: "_ElementContext",
    log_buffer: io.StringIO,
) -> int:
    """Delete this instance's disposable outputs, returning how many paths went.

    Safe to run as soon as the instance's members are done: a disposable port
    is validated to be uncheckpointed, and a collector reads a chain's outputs
    only through the checkpointed ports it fans in on.
    """
    removed = 0
    for mid in task.member_ids:
        member = wctx.dag.nodes[mid]
        removed += dispose_step_outputs(member, elem_ctx.own_outputs(mid))
    if removed:
        with execution_context(
            step_id=task.member_ids[0], instance=_chain_instance(task)
        ), capture_output(log_buffer, tap=_live_log_tap(wctx)):
            print(f"disposed {removed} path(s) for instance {task.instance_index}")
    return removed


#: Longest part of a label taken from swept params.
_MAX_COMBO_LABEL = 60


def file_name(item: Any) -> str | None:
    """The last part of a path or URL whose name has an extension, else None."""
    if not isinstance(item, (str, os.PathLike)):
        return None
    name = re.split(r"[\\/]", str(item))[-1]
    return name if os.path.splitext(name)[1] not in ("", ".") else None


def instance_label(item: Any, combo: Mapping[str, Any] | None = None) -> str | None:
    """A short name for one instance of a chain, or None when it has none.

    Args:
        item: The fan out item. A path gives its file name, other text and
            numbers give themselves.
        combo: The instance's swept params, added as ``name=value``.
    """
    parts = []
    if isinstance(item, (str, os.PathLike, int, float)):
        parts.append(file_name(item) or str(item))
    if combo:
        swept = ", ".join(f"{name}={value}" for name, value in combo.items())
        parts.append(swept[:_MAX_COMBO_LABEL])
    return " ".join(parts) or None


def _chain_instance(task: ChainInstanceTask) -> ChainInstance:
    return ChainInstance(
        chain=task.chain or task.member_ids[0],
        index=task.instance_index,
        label=instance_label(task.item, task.combo),
    )


def _instance_discriminator_kwargs(task: ChainInstanceTask) -> dict[str, Any]:
    """Discriminator inputs identifying one instance within its chain."""
    disc: dict[str, Any] = {
        "index": task.instance_index,
        "param_overrides": task.combo,
    }
    if task.has_item:
        disc["item"] = task.item
    return disc


def instance_cache_readable(node: Any, base_hash: str | None) -> bool:
    """Whether a fanned out member's instance checkpoints may be read.

    Any member with outputs and a hash may be served from an instance
    checkpoint, whether or not this run's policy saves it, just as a plain
    step loads from cache regardless of policy. ``checkpoint: never`` opts a
    member out entirely; disposing members are always ``never``.

    Args:
        node: The member's DAG node.
        base_hash: The member's step hash.

    Returns:
        True when the member's instance checkpoints are looked up.
    """
    if not base_hash or node.spec.sink or not node.spec.outputs:
        return False
    return node.step.checkpoint != "never"


def member_instance_hash(
    task: ChainInstanceTask, wctx: WorkerContext, store: Any, mid: str
) -> str | None:
    """This instance's checkpoint address for member ``mid``, or ``None``.

    ``None`` when there is no store or the member's instance cache is not
    readable (see :func:`instance_cache_readable`). Whether the member is
    saved is a separate question, answered by ``task.checkpoint_members``.
    """
    if store is None:
        return None
    if not instance_cache_readable(wctx.dag.nodes[mid], wctx.step_hashes.get(mid)):
        return None
    return member_addresses(task, wctx, mid)[0]


def member_addresses(
    task: ChainInstanceTask, wctx: WorkerContext, mid: str
) -> tuple[str, str | None]:
    """This instance's two possible addresses for member ``mid``.

    Returns:
        The address from the member's current hash, then the one from its
        hash under the earlier pipeline input rule, None when the rules agree.
    """
    discriminator = instance_discriminator(**_instance_discriminator_kwargs(task))
    earlier = wctx.legacy_hashes.get(mid)
    return (
        derive_instance_hash(wctx.step_hashes[mid], discriminator),
        None if earlier is None else derive_instance_hash(earlier, discriminator),
    )


def certainly_empty(member_ids, dag, prefiltered) -> set[str]:
    """Chain members sure to report None for an instance.

    The prefiltered members, and in turn every member that reads one of them
    as a data input: the rule of :func:`_empty_upstream`, applied before the
    instance runs. Such a member is never invoked, so it reads none of its
    other inputs either.

    Args:
        member_ids: The chain members this instance runs, in order.
        dag: The pipeline DAG.
        prefiltered: The members the span index decided (``task.prefiltered``).
    """
    empty = set(prefiltered)
    if not empty:
        return empty
    inside = set(member_ids)
    for mid in member_ids:
        if mid not in empty and any(
            source in empty for source, _ in _data_sources(dag, mid, inside)
        ):
            empty.add(mid)
    return empty


def _data_sources(dag, mid: str, inside: set[str]) -> list[tuple[str, str]]:
    """The in-chain outputs a member reads as data inputs, as ``(step, output)``.

    Only ``inputs`` count, not ``params``.
    """
    data_ports = set(dag.nodes[mid].step.inputs)
    return [
        (edge.source_step_id, edge.source_output)
        for edge in dag.edges
        if edge.target_step_id == mid
        and edge.source_step_id in inside
        and edge.target_input in data_ports
        and edge.source_output
    ]


def _resumable_members(
    task: ChainInstanceTask, wctx: WorkerContext, store: Any, empty: set[str]
) -> tuple[set[str], set[str]]:
    """Probe this instance's cache, returning ``(cached, skippable)`` members.

    See :func:`resumable_members`. Both are empty when there is no store or
    the run is forced.
    """
    if store is None or wctx.force:
        return set(), set()

    def probe(mid: str) -> bool:
        inst_hash = member_instance_hash(task, wctx, store, mid)
        return inst_hash is not None and store.has_checkpoint(
            mid, instance_hash=inst_hash
        )

    return resumable_members(task, wctx.dag, empty, probe, wctx.force_steps)


def resumable_members(
    task: ChainInstanceTask,
    dag: Any,
    empty: set[str],
    probe: Callable[[str], bool],
    force_steps: frozenset[str] = frozenset(),
) -> tuple[set[str], set[str]]:
    """This instance's ``(cached, skippable)`` members, given a cache probe.

    ``skippable`` holds the members this instance can skip because nothing
    that still runs reads them.

    A chain instance runs its members in order and consults the cache one
    member at a time, so a chain whose cached members all sit near the end
    re-ran every earlier member on every run even when those cached members
    were hits for every instance. On a survey-scale fan-out that is most of the
    cost of the run: the checkpoint is found, but only after everything that
    produced it has been recomputed to reach it.

    Need is propagated backwards from the members that must produce a value:
    the ones read outside the chain, the ones a recipe names in its ``outputs``
    block, sinks, output-less steps, steps that regenerate artifacts, and the
    last member. A member holding a checkpoint for this instance is loaded
    rather than computed, so it needs no inputs and need stops there. Whatever
    is left unneeded is skipped.

    The invariant that makes this safe is about reference resolution, not cost.
    A skipped member is never recorded into the element context, and
    ``_ElementContext.get`` falls through to the parent when a step is absent
    from its store - which for a chain member is another instance's value or
    the whole fanned-out list, silently. So a member may only be skipped when
    every consumer of it is itself skipped or is a cache hit, since a hit loads
    its outputs and never resolves its inputs. Propagating need through
    uncached members is exactly that condition. It relies on every reference
    producing a DAG edge: ``extract_edge_refs`` covers ``inputs`` and
    ``params`` including nested lists and dicts, and ``depends_on``,
    ``map_over`` and ``collect`` are edged separately by the DAG builder.

    Members are probed last first. Whether a member is needed depends only on
    the members after it, so a member already left unneeded by the hits found
    so far is not probed at all: a chain whose last member hits costs one
    probe per instance. A member the client's cache listing ruled out
    (``task.maybe_cached``) is a certain miss and is not probed either.

    A member in ``empty`` (see :func:`certainly_empty`) needs no inputs either,
    since it reports None without running, so need stops there as it does at a
    hit. A prefiltered member is not probed itself. A member that is empty
    only because of what it reads is probed as any other, so an entry it
    already holds is a hit and is not saved again. A member the empty instance
    index holds (``task.held_empty``) is a hit without a probe.

    An empty member this run saves is kept even where the members that read
    it are empty too, unless they are cache hits: its None is then recorded,
    so the step is held for every instance, as it was when need passed
    through it.

    Args:
        task: The chain instance.
        dag: The pipeline DAG.
        empty: The members sure to report None for this instance.
        probe: Whether the cache holds a member's result for this instance.
            The worker asks the store; :func:`predict_members` goes by the
            cache listing.
        force_steps: Members computed whatever the cache holds.
    """
    member_ids = list(task.member_ids)
    cached: set[str] = set(task.held_empty)
    decided = set(empty)
    outside = task.read_outside
    if outside is None:
        outside = chain_external_readers(member_ids, dag)
    saves = empty & task.checkpoint_members

    def skippable() -> set[str]:
        kept = saves
        if saves:
            kept = saves - skippable_members(
                member_ids, dag, cached | task.prefiltered, outside
            )
        return skippable_members(
            member_ids, dag, cached | decided, set(outside) | kept
        )

    for mid in reversed(member_ids):
        if mid in force_steps or mid in task.prefiltered or mid in cached:
            continue
        if task.maybe_cached is not None and mid not in task.maybe_cached:
            continue
        if mid in skippable():
            continue
        if probe(mid):
            cached.add(mid)
    return cached, skippable()


def predict_members(
    task: ChainInstanceTask,
    dag: Any,
    *,
    readable: bool,
    force_steps: frozenset[str] = frozenset(),
) -> dict[str, str]:
    """What each member is expected to do for this instance, before it runs.

    The rule of the worker (:func:`_run_chain_members`), with a listed entry
    taken as cached and no read of the store. The worker can still find more
    to do, when a listed entry is an interrupted write, or less, when an op
    or an entry turns out to hold nothing.

    Within one chain the answer depends only on the task's ``prefiltered``,
    ``held_empty`` and ``maybe_cached`` members, so a caller with many tasks
    needs one call per distinct set of those.

    Args:
        task: The chain instance, after the cache listing and the span index.
        dag: The pipeline DAG.
        readable: Whether the run may read the cache: it has a store and is
            not forced.
        force_steps: Members computed whatever the cache holds.

    Returns:
        ``compute``, ``cached``, ``empty`` or ``skipped`` for each member.
    """
    empty = certainly_empty(
        task.member_ids, dag, task.prefiltered | set(task.held_empty)
    )
    cached: set[str] = set()
    skippable: set[str] = set()
    if readable:
        listed = task.maybe_cached or frozenset()
        cached, skippable = resumable_members(
            task, dag, empty, listed.__contains__, force_steps
        )

    def outcome(mid: str) -> str:
        if mid in skippable:
            return "skipped"
        if mid in task.held_empty:
            return "empty"
        if mid in cached:
            return "cached"
        return "empty" if mid in empty else "compute"

    return {mid: outcome(mid) for mid in task.member_ids}


def skippable_members(
    member_ids, dag, cached: set[str], read_outside=None
) -> set[str]:
    """Chain members that one instance can skip, given its cached members.

    The rule of :func:`_resumable_members`, without the cache probes, so a plan
    preview can apply it to predicted cache state.

    Args:
        member_ids: The chain members this instance runs, in order.
        dag: The pipeline DAG.
        cached: Members holding a checkpoint for this instance.
        read_outside: Members a step outside the chain still reads. ``None``
            counts every outside reader, whether or not it runs.

    Returns:
        The members nothing that still runs reads.
    """
    if not cached:
        return set()
    member_ids = list(member_ids)
    inside = set(member_ids)
    if read_outside is None:
        read_outside = chain_external_readers(member_ids, dag)
    producers: dict[str, set[str]] = {}
    needed = {member_ids[-1]} | (set(read_outside) & inside)
    for edge in dag.edges:
        if edge.source_step_id in inside and edge.target_step_id in inside:
            producers.setdefault(edge.target_step_id, set()).add(edge.source_step_id)
    for mid in member_ids:
        member = dag.nodes[mid]
        # A step whose value nothing reads may still be the point of the run.
        # Sinks and output-less steps exist only for their side effects, and a
        # regenerate policy is a step saying outright that running it writes
        # artifacts.
        if member.spec.sink or not member.spec.outputs:
            needed.add(mid)
        elif member.step.regenerate not in (None, "never"):
            needed.add(mid)

    for mid in reversed(member_ids):
        if mid in needed and mid not in cached:
            needed |= producers.get(mid, set())
    return inside - needed


def precheck_inputs(member_ids, dag) -> dict[str, tuple[str, str]]:
    """Chain members a span precheck can decide, with the output each one reads.

    A member qualifies when its implementation declares ``span_precheck`` and
    the precheck's input port is the only thing it takes from inside the
    chain: every param and any other input then comes from outside the chain
    and can be resolved before the instance runs. Sinks, members with setup or
    teardown and members that regenerate artifacts never qualify, since
    skipping them would skip a side effect.

    Args:
        member_ids: The chain members, in order.
        dag: The pipeline DAG.

    Returns:
        ``{member: (source step, source output)}``.
    """
    inside = set(member_ids)
    found: dict[str, tuple[str, str]] = {}
    for mid in member_ids:
        node = dag.nodes[mid]
        impl = node.implementation
        precheck = getattr(impl, "span_precheck", None)
        if precheck is None or impl.setup or impl.teardown or node.spec.sink:
            continue
        if node.step.regenerate not in (None, "never"):
            continue
        if not isinstance(node.step.inputs.get(precheck.input), str):
            continue
        in_chain = [
            edge for edge in dag.edges
            if edge.target_step_id == mid and edge.source_step_id in inside
        ]
        if len(in_chain) != 1:
            continue
        edge = in_chain[0]
        if edge.target_input != precheck.input or not edge.source_output:
            continue
        found[mid] = (edge.source_step_id, edge.source_output)
    return found


def chain_external_readers(member_ids, dag, ignored=frozenset()) -> set[str]:
    """Chain members whose outputs something outside the chain reads.

    Membership is by DAG edge, plus any member a recipe names in its
    ``outputs`` block, which is a reader the edges do not show. Readers in
    ``ignored`` (steps a targeted run never reaches) do not count.
    """
    inside = set(member_ids)
    read = {
        edge.source_step_id
        for edge in dag.edges
        if edge.source_step_id in inside
        and edge.target_step_id not in inside
        and edge.target_step_id not in ignored
    }
    declared = getattr(dag.recipe, "outputs", None) or {}
    for output in declared.values():
        step_id = getattr(output, "step_id", None)
        if step_id in inside:
            read.add(step_id)
    return read


def running_readers(member_ids, dag, running) -> set[str]:
    """Chain members that a step this run runs reads from outside the chain.

    A reader that is untargeted, pruned, loaded from cache or marker skipped
    reads nothing, so it keeps no member needed. A member named in the recipe
    outputs block always counts.

    Args:
        member_ids: The chain members the run runs.
        dag: The pipeline DAG.
        running: The step ids the run computes (the plan's ``must_run``).

    Returns:
        The members whose values the run still needs outside the chain.
    """
    return chain_external_readers(
        member_ids, dag, frozenset(set(dag.nodes) - set(running))
    )


def _externally_read_members(
    task: ChainInstanceTask, wctx: WorkerContext
) -> set[str]:
    """Chain members whose outputs something outside the chain reads.

    The client keeps a MemberResult per member per instance until the chain
    finalizes, and an uncheckpointed member carries its output by value. On a
    survey-scale fan-out that is the dominant cost of the run: measured at 76
    MiB per instance on HB1603's per-file chain, which is 57 GiB by instance
    766 - and every byte of it for members nothing outside the chain ever looks
    at, since within the chain each member reads the previous one's value out
    of the element context in the worker.

    Membership is by DAG edge, plus any member a recipe names in its ``outputs``
    block, which is a reader the edges do not show.

    Only *heavy* outputs are dropped on the strength of this: a small
    JSON-native result (a count, a path, a params dict) costs nothing to carry
    and ``result.outputs`` is expected to hold it. The rule is the one
    :meth:`TaskClosure.heavy_value_ref_steps` already uses in the other
    direction.
    """
    return chain_external_readers(task.member_ids, wctx.dag)


def _empty_upstream(
    member: Any, task: ChainInstanceTask, wctx: WorkerContext, elem_ctx: _ElementContext
) -> bool:
    """True when a data input of this member is an in-chain output of None.

    An op may declare an instance empty by returning None: select_ping_time_range
    does with allow_empty, for a file the window does not touch. Nothing
    downstream of it can run on None, so every later member of the chain that
    reads it is empty for the same instance, and reports None outputs without
    being invoked. The fan-in at the end drops them.

    Only ``inputs`` count, not ``params``, and only an output that was actually
    recorded for this instance: a member skipped by _resumable_members has no
    record, and is not empty.
    """
    sources = _data_sources(wctx.dag, member.step.id, set(task.member_ids))
    for source, output in sources:
        produced = elem_ctx.own_outputs(source)
        if produced is not None and output in produced and produced[output] is None:
            return True
    return False


#: Most JSON text of one instance's saved outputs that a worker hands back to
#: the client in place of a reload from the cache.
_CARRIED_JSON_CHARS = 64 * 2**10


def _carried_json(out: dict[str, Any] | None) -> dict[str, Any] | None:
    """A saved result small enough to hand back, as a reload would give it.

    The client reads each saved instance of a fan-out back one at a time when
    a step outside the chain reads the member: about a quarter second each
    against a bucket, so most of an hour for a survey of raw file scans. A
    small JSON result is handed back with the task instead. It goes through
    JSON so it equals the saved value (a tuple comes back a list).

    Returns:
        The outputs, or None when one is not saved as JSON or the text is
        over the limit.
    """
    from aa_recipe_manager.executor.checkpoint import _is_json_safe

    if not out or not _is_json_safe(out):
        return None
    text = json.dumps(out)
    if len(text) > _CARRIED_JSON_CHARS:
        return None
    return json.loads(text)


def _inline_outputs(
    out: dict[str, Any] | None,
    checkpointed: bool,
    externally_read: bool,
    client_reads: bool = False,
) -> dict[str, Any] | None:
    """What of a member's result travels back to the client, and is then kept.

    A checkpointed member's result travels only when the client would read it
    back and it is small JSON (see _carried_json); otherwise the client reloads
    it lazily. A result that is not checkpointed travels unless it is heavy
    and has no reader outside the chain; see _externally_read_members.
    """
    from aa_recipe_manager.parallel import _UNSERIALIZABLE, _json_native

    if checkpointed:
        return _carried_json(out) if client_reads else None
    if externally_read or _json_native(out) is not _UNSERIALIZABLE:
        return out or {}
    return None


def _members_read_inside_chain(
    task: ChainInstanceTask, wctx: WorkerContext, skippable: set[str]
) -> set[str]:
    """Members whose value another member of this chain still has to read.

    A cache hit is recorded into the element context so a later member can
    resolve a reference to it, and that recording is the only reason the worker
    loads it at all: the client reloads every checkpointed member from the
    store when it folds the chain in (``_member_outputs``). So a hit that no
    surviving member reads was being opened from the bucket twice and used
    once. On HB1603 both fanned-in members are in exactly that position, which
    is 6644 wasted zarr opens over GCS per run.

    A skipped consumer reads nothing, so it does not count. A consumer that
    turns out to be a hit reads nothing either, but that is not known until the
    loop reaches it, so it is counted here and the load is kept.
    """
    inside = set(task.member_ids)
    return {
        edge.source_step_id
        for edge in wctx.dag.edges
        if edge.source_step_id in inside
        and edge.target_step_id in inside
        and edge.target_step_id not in skippable
    }


def _save_member(
    task: ChainInstanceTask,
    store: Any,
    mid: str,
    inst_hash: str | None,
    out: dict[str, Any] | None,
    artifact_paths: list[str],
) -> bool:
    """Save one member's result for this instance, when the policy says so.

    An empty instance (every output None, as when a time window excludes the
    file) is saved too, as JSON nulls, so a later run finds it cached instead
    of streaming the file again to rediscover that it is empty.

    Returns:
        True when a checkpoint was written.
    """
    if mid not in task.checkpoint_members or inst_hash is None or not out:
        return False
    store.save(
        mid,
        out,
        artifacts=artifact_paths,
        instance_hash=inst_hash,
        instance_index=task.instance_index,
        instance_discriminator=instance_discriminator(
            **_instance_discriminator_kwargs(task)
        ),
        write_token=task.write_token,
        raw_inputs=task.raw_inputs,
    )
    return True


def _holds_nothing(out: dict[str, Any] | None, artifact_paths: list[str]) -> bool:
    """Whether a result is empty: outputs that are all None, and no files."""
    return (
        bool(out) and not artifact_paths and all(v is None for v in out.values())
    )


def _keep_member(
    task: ChainInstanceTask,
    store: Any,
    mid: str,
    inst_hash: str | None,
    out: dict[str, Any] | None,
    artifact_paths: list[str],
) -> tuple[bool, bool]:
    """Keep one member's result for this instance, when the policy says so.

    A result that holds nothing (every output None, no artifact files) at an
    address with no listed entry is not saved: the client records it in the
    empty instance index, one file for the whole step. Any other result is
    saved as an entry (:func:`_save_member`).

    Returns:
        Whether the result is kept, and whether as an index record.
    """
    if mid not in task.checkpoint_members or inst_hash is None or not out:
        return False, False
    if mid in task.unlisted and _holds_nothing(out, artifact_paths):
        return True, True
    return _save_member(task, store, mid, inst_hash, out, artifact_paths), False


def _held_as_none(
    task: ChainInstanceTask, store: Any, mid: str, inst_hash: str | None
) -> bool:
    """Whether a prefiltered member's None result is in the cache already.

    A prefiltered member is not probed (see :func:`_resumable_members`), so
    it would otherwise be saved again on every run. True only when this run
    saves the member, the client's cache listing shows its key, and the
    entry's sidecar records every output as None. An entry that holds
    values, or cannot show what it holds, is saved over.
    """
    if mid not in task.prefiltered or mid not in task.checkpoint_members:
        return False
    if inst_hash is None or task.maybe_cached is None:
        return False
    if mid not in task.maybe_cached:
        return False
    return store.saved_as_none(mid, instance_hash=inst_hash)


def _run_chain_members(
    task: ChainInstanceTask,
    wctx: WorkerContext,
    store: Any,
    elem_ctx: _ElementContext,
    log_buffer: io.StringIO,
    members: list[MemberResult],
) -> None:
    """Run every member of one chain instance, appending to ``members``."""
    empty = certainly_empty(
        task.member_ids, wctx.dag, task.prefiltered | set(task.held_empty)
    )
    cached, skippable = _resumable_members(task, wctx, store, empty)
    externally_read = _externally_read_members(task, wctx)
    # The members the client reads back when it folds the chain in.
    client_reads = (
        externally_read if task.read_outside is None else task.read_outside
    )
    # Remote data this instance computes on several times is downloaded once,
    # unless a lazy result leaves the chain and would hold it in memory.
    saved = task.checkpoint_members | cached | skippable
    keep_reads = externally_read <= saved
    read_in_chain = _members_read_inside_chain(task, wctx, skippable | empty)
    instance = _chain_instance(task)
    with capture_output(log_buffer, tap=_live_log_tap(wctx)):
        for mid in task.member_ids:
            try:
                if mid in skippable:
                    # Nothing still to run reads this member (see
                    # _resumable_members), so its output is never materialized. It
                    # still reports a result: the client indexes every member of
                    # every instance when it folds the chain in.
                    members.append(
                        MemberResult(
                            step_id=mid,
                            disposition="skipped",
                            tier=None,
                            elapsed=0.0,
                            artifacts=[],
                            checkpointed=False,
                        )
                    )
                    continue
                member = wctx.dag.nodes[mid]
                inst_hash = member_instance_hash(task, wctx, store, mid)

                start = time.perf_counter()
                if mid in task.held_empty:
                    out = {port: None for port in (member.spec.outputs or {})}
                    elem_ctx.record(mid, out)
                    members.append(
                        MemberResult(
                            step_id=mid,
                            disposition="hit",
                            tier=task.held_empty[mid],
                            elapsed=0.0,
                            artifacts=[],
                            checkpointed=True,
                            instance_hash=inst_hash,
                            inline_outputs=out,
                            recorded_empty=True,
                            empty=True,
                        )
                    )
                    continue
                if mid in cached:
                    spans = None
                    holds_nothing = False
                    carried = None
                    if mid in read_in_chain:
                        # What loading prints belongs to this file's log.
                        with execution_context(
                            step_id=mid, instance=_chain_instance(task)
                        ):
                            out = store.load(
                                mid, instance_hash=inst_hash, keep_reads=keep_reads
                            )
                        elem_ctx.record(mid, out or {})
                        holds_nothing = _holds_nothing(out, [])
                        if mid in task.report_spans:
                            spans = dataset_coord_spans(out)
                        if mid in client_reads:
                            carried = _carried_json(out)
                    elif mid in client_reads:
                        carried = _carried_json(
                            store.load_json(mid, instance_hash=inst_hash)
                        )
                    members.append(
                        MemberResult(
                            step_id=mid,
                            disposition="hit",
                            tier=store.hit_tier(mid, instance_hash=inst_hash) or "user",
                            elapsed=time.perf_counter() - start,
                            artifacts=[],
                            checkpointed=True,
                            instance_hash=inst_hash,
                            inline_outputs=carried,
                            coord_spans=spans,
                            empty=holds_nothing,
                        )
                    )
                    continue

                if wctx.only_targets and mid not in wctx.only_targets:
                    raise PipelineExecutionError(
                        mid,
                        f"run only: instance {task.instance_index} of upstream "
                        f"step {mid!r} is not cached",
                        original=UpstreamNotCachedError(
                            sorted(wctx.only_targets), [mid]
                        ),
                    )

                if mid in empty or _empty_upstream(member, task, wctx, elem_ctx):
                    out = {port: None for port in (member.spec.outputs or {})}
                    elem_ctx.record(mid, out)
                    recorded = False
                    saved = _held_as_none(task, store, mid, inst_hash)
                    if not saved:
                        saved, recorded = _keep_member(
                            task, store, mid, inst_hash, out, []
                        )
                    if recorded:
                        tier = store.write_tier
                    elif saved:
                        tier = store.hit_tier(mid, instance_hash=inst_hash)
                    else:
                        tier = None
                    # Carried inline even when saved: the client would
                    # otherwise reload thousands of saved nulls one at a time.
                    members.append(
                        MemberResult(
                            step_id=mid,
                            disposition="computed",
                            tier=tier,
                            elapsed=0.0,
                            artifacts=[],
                            checkpointed=saved,
                            instance_hash=inst_hash,
                            inline_outputs=out,
                            recorded_empty=recorded,
                            empty=True,
                        )
                    )
                    continue

                artifact_paths: list[str] = []
                checkpointed = recorded = False
                save_seconds = 0.0
                # store.save runs inside this execution_context too -- see the
                # matching comment in run_step_task for why.
                with execution_context(
                    mode="direct",
                    user_cache_dir=wctx.user_cache_dir,
                    step_id=mid,
                    artifacts_dir=wctx.outputs_dir,
                    temp_dir=_task_temp_dir(
                        wctx, f"{mid}-{task.instance_index}"
                    ),
                    storage_options=wctx.storage_options,
                    artifact_sink=artifact_paths,
                    instance=instance,
                ):
                    out = execute_step(
                        member, elem_ctx, wctx.pipeline_inputs,
                        param_overrides=task.combo,
                    )

                    save_start = time.perf_counter()
                    checkpointed, recorded = _keep_member(
                        task, store, mid, inst_hash, out, artifact_paths
                    )
                    if checkpointed:
                        save_seconds = time.perf_counter() - save_start
                elem_ctx.record(mid, out or {})
                spans = dataset_coord_spans(out) if checkpointed else None
                members.append(
                    MemberResult(
                        step_id=mid,
                        disposition="computed",
                        tier=store.write_tier if checkpointed else None,
                        elapsed=time.perf_counter() - start,
                        artifacts=artifact_paths,
                        checkpointed=checkpointed,
                        instance_hash=inst_hash,
                        # A recorded result has no entry to load it back from.
                        inline_outputs=out
                        if recorded
                        else _inline_outputs(
                            out,
                            checkpointed,
                            mid in externally_read,
                            mid in client_reads,
                        ),
                        recorded_empty=recorded,
                        save_seconds=save_seconds,
                        coord_spans=spans,
                        empty=_holds_nothing(out, artifact_paths),
                    )
                )
            except BaseException as exc:
                attribute_error(exc, mid, task.instance_index, task.item)
                raise
