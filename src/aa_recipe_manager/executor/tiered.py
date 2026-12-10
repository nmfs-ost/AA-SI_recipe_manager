# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""TieredCheckpointStore: ordered-tier cache lookup with one write tier.

Wraps single-root :class:`~aa_recipe_manager.executor.checkpoint.
CheckpointManager` instances behind the same narrow interface the executor
and planner already consume (``has_checkpoint`` / ``has_marker`` / ``load``
/ ``save`` / ``save_marker``), so tiering is invisible to them.

Tier policy (see ``global_cache_plan.md`` §4.2, §9.3):

* **Normal runs** (``write_tier="user"``) read ``[user, survey]`` — first
  hit wins — and write only to the user tier.
* **Curated runs** (``write_tier="survey"``) read ``[survey]`` only (a hit
  in the curator's private cache would silently fail to warm the shared
  tier) and write to the survey tier. Pickle-format artifacts are rejected
  before anything is written: pickles are not portable across environments,
  so they are ineligible for the shared tier.
* **Side-effect markers** are read from and written to the *user* tier
  unconditionally, in both modes: a shared marker would let one user's run
  skip generating plots/exports that another user never received.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Collection, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from aa_recipe_manager.executor.checkpoint import CheckpointManager

USER_TIER = "user"
SURVEY_TIER = "survey"
CACHE_WRITE_TIERS = (USER_TIER, SURVEY_TIER)
#: Threads asking remote cache tiers what they hold.
PROBE_THREADS = 8


def probe_map(fn: Callable[[Any], Any], items: list[Any], remote: bool) -> list[Any]:
    """``fn`` over ``items``, in threads when a remote tier answers each call.

    Args:
        fn: A cache probe.
        items: What to probe.
        remote: Whether a probed tier is remote, where each call waits on the
            network.

    Returns:
        The results in the order of ``items``.
    """
    if not remote or len(items) < 2:
        return [fn(item) for item in items]
    with ThreadPoolExecutor(max_workers=PROBE_THREADS) as pool:
        return list(pool.map(fn, items))


@runtime_checkable
class CheckpointStore(Protocol):
    """The narrow checkpoint interface consumed by the planner and executors."""

    def has_checkpoint(
        self, step_id: str, *, instance_hash: str | None = None
    ) -> bool: ...

    def has_marker(self, step_id: str) -> bool: ...

    def recorded_artifacts(self, step_id: str) -> list[str] | None: ...

    def load(
        self,
        step_id: str,
        *,
        instance_hash: str | None = None,
        keep_reads: bool = False,
    ) -> dict[str, Any]: ...

    def save(
        self,
        step_id: str,
        outputs: dict[str, Any],
        *,
        artifacts: list[str] | None = None,
        instance_hash: str | None = None,
        instance_index: int | None = None,
        instance_discriminator: dict[str, Any] | None = None,
        write_token: str | None = None,
        raw_inputs: dict[str, Any] | None = None,
    ) -> None: ...

    def save_marker(
        self,
        step_id: str,
        *,
        artifacts: list[str] | None = None,
        raw_inputs: dict[str, Any] | None = None,
    ) -> None: ...


class TieredCheckpointStore:
    """Ordered read tiers over content-addressed checkpoint managers.

    Because entries are content-addressed, a curated (survey-tier) entry
    written by one run has exactly the key a later user run computes for the
    same work — the cross-user hit is pure hash coincidence, no linking.
    """

    def __init__(
        self,
        *,
        user: CheckpointManager,
        survey: CheckpointManager | None = None,
        write_tier: str = USER_TIER,
        legacy_hashes: Mapping[str, str] | None = None,
    ) -> None:
        if write_tier not in CACHE_WRITE_TIERS:
            raise ValueError(
                f"unknown cache write tier {write_tier!r}; expected one of "
                f"{CACHE_WRITE_TIERS}"
            )
        if write_tier == SURVEY_TIER and survey is None:
            raise ValueError(
                "cache_write_tier='survey' requires a survey cache root "
                "(set survey_cache_dir in the run config or pass "
                "--survey-cache-dir)"
            )
        self._managers: dict[str, CheckpointManager] = {USER_TIER: user}
        if survey is not None:
            self._managers[SURVEY_TIER] = survey
        self.write_tier = write_tier
        if write_tier == SURVEY_TIER:
            # Curated runs must warm the shared tier, never their private one.
            self._read_order = [SURVEY_TIER]
        else:
            self._read_order = [USER_TIER] + (
                [SURVEY_TIER] if survey is not None else []
            )
        # Step hashes under the earlier pipeline input rule, where they differ
        # (see ``compute_step_fingerprints``). Entries saved before the rule
        # changed sit at these addresses and are still read.
        self._legacy_hashes: dict[str, str] = dict(legacy_hashes or {})
        # Current hash of each step adopt_legacy switched to its earlier hash.
        self._adopted: dict[str, str] = {}
        self._remote = any(not m.location.is_local for m in self._managers.values())
        self._hit_tier: dict[str, str] = {}
        # Per-instance (map_over/sweep) hit tier, keyed by (step_id, instance_hash).
        self._instance_hit_tier: dict[tuple[str, str], str] = {}
        # Guards the two hit-tier maps: a threaded backend probes and saves from
        # several tasks at once (Stage 9). Process workers each hold their own
        # store, so the lock only ever matters within one process.
        self._lock = threading.Lock()

    # -- introspection (manifest / logging) ----------------------------------

    @property
    def run_id(self) -> str:
        return self._managers[self.write_tier].run_id

    def tier_roots(self) -> dict[str, str]:
        """Tier name -> cache root URL, for the run manifest."""
        return {name: str(mgr.location) for name, mgr in self._managers.items()}

    @property
    def legacy_hashes(self) -> dict[str, str]:
        """Earlier-rule hashes of the steps :meth:`adopt_legacy` did not switch.

        Fanned out steps among them have their instances looked up at both
        addresses, and recorded at the current one (:meth:`write_alias`).
        """
        return dict(self._legacy_hashes)

    def adopt_legacy(self, skip: Collection[str] = ()) -> dict[str, str]:
        """Switch each step held only at its earlier-rule hash to that hash.

        A step whose entry was saved before the pipeline input rule changed
        has nothing at its current hash. Such a step is addressed by its
        earlier hash, in every tier, until :meth:`alias_adopted` records the
        entry at its current hash. An address holds the step when a read tier
        holds its entry there, or the user tier its side effect marker.

        Args:
            skip: Steps left at their current hash, such as forced steps and
                fanned out steps, which hold no entry of their own.

        Returns:
            The hash each step is addressed by now.
        """
        current = self._managers[USER_TIER].hashes
        pending = sorted(set(self._legacy_hashes) - set(skip))

        def only_at_legacy(step_id: str) -> bool:
            if self._holding(step_id, current[step_id]) is not None:
                return False
            legacy = self._legacy_hashes[step_id]
            if self._holding(step_id, legacy) is None:
                return False
            return not self.aliased_elsewhere(step_id, legacy, current[step_id])

        found = probe_map(only_at_legacy, pending, self._remote)
        for step_id, only in zip(pending, found):
            if not only:
                continue
            legacy = self._legacy_hashes.pop(step_id)
            self._adopted[step_id] = current[step_id]
            current[step_id] = legacy
            for manager in self._managers.values():
                manager.use_hash(step_id, legacy)
        return current

    def alias_adopted(self) -> set[str]:
        """Record each adopted step's entry at its current hash, and use that.

        See :meth:`write_alias`. A step whose alias cannot be written, because
        an artifact of its earlier entry is gone, goes back to its current
        hash as well: the run computes it, and saves it at that address.

        Returns:
            The steps whose alias was written.
        """
        steps = sorted(self._adopted)
        earlier = self._managers[USER_TIER].hashes
        done = self.write_aliases(
            [(step_id, self._adopted[step_id], earlier[step_id]) for step_id in steps]
        )
        for step_id in steps:
            current = self._adopted.pop(step_id)
            for manager in self._managers.values():
                manager.use_hash(step_id, current)
            with self._lock:
                self._hit_tier.pop(step_id, None)
        return {step_id for step_id, written in zip(steps, done) if written}

    def write_aliases(self, items: list[tuple[str, str, str]]) -> list[bool]:
        """:meth:`write_alias` over ``(step_id, step_hash, earlier_hash)`` items."""
        return probe_map(lambda item: self.write_alias(*item), items, self._remote)

    def write_alias(self, step_id: str, step_hash: str, earlier_hash: str) -> bool:
        """Record the entry held at ``earlier_hash`` at ``step_hash`` too.

        The alias sidecar goes to the write tier, or the user tier for a side
        effect marker, and points at the entry's artifacts where they are (see
        ``CheckpointManager.write_alias``).

        Args:
            step_id: The step.
            step_hash: Its current hash, or an instance's current address.
            earlier_hash: The hash or address the entry was saved at.

        Returns:
            Whether an alias was written; False when no tier holds a complete
            entry at ``earlier_hash``, or it is recorded at another hash
            already (:meth:`aliased_elsewhere`).
        """
        found = self._holding(step_id, earlier_hash)
        if found is None or self.aliased_elsewhere(step_id, earlier_hash, step_hash):
            return False
        tier, meta = found
        target = USER_TIER if meta.marker else self.write_tier
        return self._managers[target].write_alias(
            meta, step_hash, self._managers[tier]
        )

    def aliased_elsewhere(
        self, step_id: str, earlier_hash: str, step_hash: str
    ) -> bool:
        """Whether a run recorded the entry at ``earlier_hash`` at another hash.

        Given the values a run passed, an entry saved under the earlier rule
        has one current hash, unless the contents of a fingerprinted folder
        left at its default changed since. A run that found the entry
        recorded it at the current hash of that time; once that hash moved,
        the entry no longer holds what the step computes, and is not used.
        """
        return any(
            manager.aliased_to(step_id, earlier_hash) not in (None, step_hash)
            for manager in self._managers.values()
        )

    def _holding(self, step_id: str, step_hash: str) -> tuple[str, Any] | None:
        """The tier and sidecar of the entry a run reads at ``step_hash``.

        A data entry counts in a read tier, a side effect marker in the user
        tier.
        """
        for tier, manager in self._managers.items():
            meta = manager.read_meta(step_id, step_hash)
            if meta is None or meta.step_hash != step_hash:
                continue
            if meta.marker and tier == USER_TIER:
                return tier, meta
            if not meta.marker and tier in self._read_order:
                return tier, meta
        return None

    def hit_tier(
        self, step_id: str, *, instance_hash: str | None = None
    ) -> str | None:
        """Which tier served (or received) this step or instance, once known."""
        with self._lock:
            if instance_hash is not None:
                return self._instance_hit_tier.get((step_id, instance_hash))
            return self._hit_tier.get(step_id)

    def entry_keys(self, step_id: str) -> set[str]:
        """Hash keys held for the step in any read tier, from one listing each.

        See :meth:`CheckpointManager.entry_keys`: a key may belong to an
        interrupted write, so a present key still needs a probe, while an
        absent one is a certain miss.
        """
        return set().union(*self.tier_entry_keys(step_id).values())

    def tier_entry_keys(self, step_id: str) -> dict[str, set[str]]:
        """:meth:`entry_keys` by tier, in read order, from the same listings."""
        return {
            tier: self._managers[tier].entry_keys(step_id)
            for tier in self._read_order
        }

    def empty_instances(
        self, step_id: str, step_hash: str | None = None
    ) -> dict[str, set[str]]:
        """Instance hashes each read tier records as empty for a mapped step.

        From one read of the empty instance index per tier (see
        ``executor/empties.py``). An entry listed at the same address takes
        precedence, which is the caller's to check.

        Args:
            step_id: The step.
            step_hash: Its base hash; the store's current one when None.

        Returns:
            The recorded hashes by tier, in read order; a tier with none is
            left out.
        """
        from aa_recipe_manager.executor.empties import read_empty_index

        found: dict[str, set[str]] = {}
        for tier in self._read_order:
            manager = self._managers[tier]
            base = step_hash or manager.hashes.get(step_id)
            if not base:
                continue
            held = read_empty_index(manager.location, step_id, base)
            if held:
                found[tier] = held
        return found

    @property
    def read_order(self) -> list[str]:
        """The tiers a cache read probes, in order."""
        return list(self._read_order)

    def manager(self, tier: str) -> CheckpointManager:
        """The checkpoint manager of one tier."""
        return self._managers[tier]

    def tiers_holding(
        self, step_id: str, *, instance_hash: str | None = None
    ) -> list[str]:
        """Every tier holding a valid checkpoint for the step, user tier first.

        Unlike :meth:`has_checkpoint` this probes every configured tier,
        whatever the read order, and records no hit tier.
        """
        found = []
        for tier, manager in self._managers.items():
            held = (
                manager.has_checkpoint(step_id, instance_hash=instance_hash)
                if instance_hash is not None
                else manager.has_checkpoint(step_id)
            )
            if held:
                found.append(tier)
        return found

    def tiers_with_marker(self, step_id: str) -> list[str]:
        """``["user"]`` when the user tier holds the step's marker, else empty."""
        return [USER_TIER] if self._managers[USER_TIER].has_marker(step_id) else []

    def survey_root(self):
        """The survey tier's cache root location, when configured."""
        survey = self._managers.get(SURVEY_TIER)
        return None if survey is None else survey.location

    def survey_hit_provenance_refs(self) -> set[str]:
        """Provenance refs recorded on the sidecars of survey-tier hits.

        Curated runs publish their provenance next to the survey cache and
        stamp each entry they write with a ``provenance_ref``; collecting the
        distinct refs across this run's survey hits tells us which curated
        environments produced the artifacts we just reused.
        """
        survey = self._managers.get(SURVEY_TIER)
        if survey is None:
            return set()
        refs: set[str] = set()
        for step_id, tier in self._hit_tier.items():
            if tier != SURVEY_TIER:
                continue
            meta = survey.read_meta(step_id)
            if meta is not None and meta.provenance_ref:
                refs.add(meta.provenance_ref)
        return refs

    def recovered_raw_inputs(
        self, preferred_step_ids: tuple[str, ...] = ()
    ) -> dict[str, Any] | None:
        """Recover the raw-file list stamped on a sidecar this run hit or wrote.

        Spans *all* tiers (user and survey): reads each touched step's sidecar
        via the tier that served it. This is the path that carries a curated
        survey run's raw files down into a user run that extends its cache — the
        stamped record already holds ``{name, size}``, so it survives even when
        the user cannot reach the original raw source.

        ``preferred_step_ids`` (the raw-file lineage, e.g. the reader step) are
        consulted first so a run with mixed-origin hits picks the authoritative
        record rather than an arbitrary one. Every entry a single run writes
        carries the same record, so within one origin this is unambiguous.

        ``source``/``origin_run_id`` are set from the current run's vantage: a
        record whose ultimate origin is this run reads as ``resolved``; one from
        another run reads as ``inherited`` (preserving the *original* resolving
        run across chained extensions).
        """
        from aa_recipe_manager.provenance.recorder import raw_inputs_record_is_resolved

        seen = set(preferred_step_ids)
        order = [sid for sid in preferred_step_ids if sid in self._hit_tier]
        order += sorted(sid for sid in self._hit_tier if sid not in seen)
        for step_id in order:
            tier = self._hit_tier.get(step_id)
            if tier is None:
                continue
            meta = self._managers[tier].read_meta(step_id)
            if meta is None or not raw_inputs_record_is_resolved(meta.raw_inputs):
                continue
            record = dict(meta.raw_inputs)
            origin = record.get("origin_run_id") or meta.run_id
            if origin and origin != self.run_id:
                record["source"] = "inherited"
            else:
                record["source"] = "resolved"
            record["origin_run_id"] = origin
            return record
        return None

    def artifact_urls(self, step_id: str) -> dict[str, str]:
        """Absolute artifact locations from the step's hit/write tier."""
        manager = self._manager_for(step_id)
        return {} if manager is None else manager.artifact_urls(step_id)

    def _manager_for(self, step_id: str) -> CheckpointManager | None:
        tier = self._hit_tier.get(step_id)
        return self._managers.get(tier) if tier is not None else None

    # -- CheckpointStore interface -------------------------------------------

    def has_checkpoint(
        self, step_id: str, *, instance_hash: str | None = None
    ) -> bool:
        for tier in self._read_order:
            manager = self._managers[tier]
            # Keep the non-fanout call signature identical so plain test doubles
            # and any narrow-interface callers stay compatible.
            found = (
                manager.has_checkpoint(step_id, instance_hash=instance_hash)
                if instance_hash is not None
                else manager.has_checkpoint(step_id)
            )
            if found:
                with self._lock:
                    self._hit_tier[step_id] = tier
                    if instance_hash is not None:
                        self._instance_hit_tier[(step_id, instance_hash)] = tier
                return True
        return False

    def saved_as_none(self, step_id: str, *, instance_hash: str) -> bool:
        """Whether a read of this instance would give None for every output.

        Asks the first read tier that holds its checkpoint, as :meth:`load`
        does. False when no tier holds one, and for an entry saved before
        sidecars recorded which outputs are None.
        """
        for tier in self._read_order:
            found = self._managers[tier].saved_as_none(
                step_id, instance_hash=instance_hash
            )
            if found is None:
                continue
            if found:
                with self._lock:
                    self._instance_hit_tier[(step_id, instance_hash)] = tier
            return found
        return False

    def recorded_artifacts(self, step_id: str) -> list[str] | None:
        """Artifacts recorded for the entry that would serve this step.

        Sinks are served by the user-tier marker (markers are user-tier only),
        so that sidecar is checked first; a data step is served by the first
        read-order tier holding a hash-matching checkpoint.
        """
        user = self._managers[USER_TIER]
        user_meta = user.read_meta(step_id)
        if user_meta is not None and user_meta.marker:
            return user.recorded_artifacts(step_id)
        for tier in self._read_order:
            manager = self._managers[tier]
            if manager.has_checkpoint(step_id):
                with self._lock:
                    self._hit_tier[step_id] = tier
                return manager.recorded_artifacts(step_id)
        return None

    def load(
        self,
        step_id: str,
        *,
        instance_hash: str | None = None,
        keep_reads: bool = False,
    ) -> dict[str, Any]:
        """Load a saved step from the tier that holds it.

        ``keep_reads`` applies to an instance of a mapped step; see
        :meth:`CheckpointManager.load`.
        """
        if instance_hash is not None:
            key = (step_id, instance_hash)
            with self._lock:
                tier = self._instance_hit_tier.get(key)
            if tier is None and self.has_checkpoint(
                step_id, instance_hash=instance_hash
            ):
                with self._lock:
                    tier = self._instance_hit_tier[key]
            if tier is None:
                raise FileNotFoundError(
                    f"no checkpoint for step {step_id!r} instance "
                    f"{instance_hash!r} in tiers {self._read_order}"
                )
            return self._managers[tier].load(
                step_id, instance_hash=instance_hash, keep_reads=keep_reads
            )
        manager = self._manager_for(step_id)
        if manager is not None:
            return manager.load(step_id)
        # No memoized tier (direct load without a prior probe): probe now.
        if self.has_checkpoint(step_id):
            return self._managers[self._hit_tier[step_id]].load(step_id)
        raise FileNotFoundError(
            f"no checkpoint for step {step_id!r} in tiers {self._read_order}"
        )

    def load_json(self, step_id: str, *, instance_hash: str) -> dict[str, Any] | None:
        """Load an instance whose outputs are all saved as JSON, else None.

        Reads the tier :meth:`load` would. See
        :meth:`CheckpointManager.load_json`.
        """
        key = (step_id, instance_hash)
        with self._lock:
            tier = self._instance_hit_tier.get(key)
        if tier is None and self.has_checkpoint(step_id, instance_hash=instance_hash):
            with self._lock:
                tier = self._instance_hit_tier[key]
        if tier is None:
            return None
        return self._managers[tier].load_json(step_id, instance_hash=instance_hash)

    def save(
        self,
        step_id: str,
        outputs: dict[str, Any],
        *,
        artifacts: list[str] | None = None,
        instance_hash: str | None = None,
        instance_index: int | None = None,
        instance_discriminator: dict[str, Any] | None = None,
        write_token: str | None = None,
        raw_inputs: dict[str, Any] | None = None,
    ) -> None:
        writer = self._managers[self.write_tier]
        if self.write_tier == SURVEY_TIER:
            # Shared-tier eligibility: only portable formats (zarr/json).
            # Checked before any artifact write so a rejected entry leaves
            # nothing behind (the commit protocol stays intact).
            from aa_recipe_manager.executor.checkpoint import _would_pickle

            for out_name, value in outputs.items():
                if _would_pickle(value, str(writer.preferred_format)):
                    raise ValueError(
                        f"step {step_id!r} output {out_name!r} would be "
                        "serialized as pickle, which is not eligible for the "
                        "shared survey cache (pickles are not portable across "
                        "environments; only zarr/json artifacts are shared). "
                        "Run with the user write tier instead."
                    )
        # Keep the non-fanout call signature identical for plain test doubles
        # (a bare ``save(step_id, outputs, artifacts=...)`` mock stays valid);
        # only pass the fan-out / concurrency / provenance kwargs when in play.
        save_kwargs: dict[str, Any] = {"artifacts": artifacts}
        if write_token is not None:
            save_kwargs["write_token"] = write_token
        if raw_inputs is not None:
            save_kwargs["raw_inputs"] = raw_inputs
        if instance_hash is not None:
            save_kwargs["instance_hash"] = instance_hash
            save_kwargs["instance_index"] = instance_index
            save_kwargs["instance_discriminator"] = instance_discriminator
        writer.save(step_id, outputs, **save_kwargs)
        # The immediate save-then-reload round trip (and the manifest) must
        # resolve against the tier that now holds the entry.
        with self._lock:
            self._hit_tier[step_id] = self.write_tier
            if instance_hash is not None:
                self._instance_hit_tier[(step_id, instance_hash)] = self.write_tier

    # -- markers: user tier only, unconditionally ----------------------------

    def has_marker(self, step_id: str) -> bool:
        return self._managers[USER_TIER].has_marker(step_id)

    def save_marker(
        self,
        step_id: str,
        *,
        artifacts: list[str] | None = None,
        raw_inputs: dict[str, Any] | None = None,
    ) -> None:
        marker_kwargs: dict[str, Any] = {"artifacts": artifacts}
        if raw_inputs is not None:
            marker_kwargs["raw_inputs"] = raw_inputs
        self._managers[USER_TIER].save_marker(step_id, **marker_kwargs)
        with self._lock:
            self._hit_tier.setdefault(step_id, USER_TIER)
