# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""Plan preview: what a run would do, per step, before it runs.

A preview computes the recipe's step hashes, asks every cache tier which steps
it holds, and plans the run exactly as :func:`plan_execution` would plan it.
For a mapped or swept step it predicts each instance's hash, which needs the
fan out source: when that source is a cached JSON list (file URLs, for
example) it is loaded and every instance is checked. Nothing is written.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from aa_recipe_manager.executor.checkpoint import (
    blockers_note,
    check_run_only,
    check_step_ids,
    compute_step_fingerprints,
    entry_dir_parts,
    plan_execution,
    resolve_checkpoint_policy,
    resolve_target_pins,
    resume_blockers,
)
from aa_recipe_manager.executor.engine.context import build_run_context
from aa_recipe_manager.executor.engine.tasks import (
    certainly_empty,
    instance_cache_readable,
    precheck_inputs,
    running_readers,
    skippable_members,
)
from aa_recipe_manager.executor.invocation import (
    _ElementContext,
    import_callable,
    param_kwargs,
)
from aa_recipe_manager.executor.spans import read_span_index
from aa_recipe_manager.executor.tiered import SURVEY_TIER, USER_TIER, probe_map
from aa_recipe_manager.parallel import (
    choose_instance_address,
    derive_instance_hash,
    expand_sweep,
    group_mapped_chains,
    instance_discriminator,
)
from aa_recipe_manager.resolver.params import parse_ref

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, MutableMapping
    from pathlib import Path

    from aa_recipe_manager.executor.tiered import TieredCheckpointStore
    from aa_recipe_manager.model.types import PipelineDAG

#: Planned dispositions. ``skipped`` is a mapped member that nothing still
#: running reads; ``unknown`` is a mapped member whose instances cannot be
#: listed before its source runs.
PLANNED = (
    "compute",
    "load-user",
    "load-survey",
    "marker",
    "skipped",
    "pruned",
    "untargeted",
    "unknown",
)
#: What becomes of a step's output: ``saved`` already in a tier,
#: ``will-save`` written by this run, ``memory-only`` kept only in memory.
CHECKPOINT = ("saved", "will-save", "memory-only")

#: The manifest disposition each planned disposition becomes.
PLANNED_TO_DISPOSITION = {
    "compute": "computed",
    "load-user": "hit-user-cache",
    "load-survey": "hit-survey-cache",
    "marker": "marker",
    "skipped": "skipped",
    "pruned": "pruned",
    "untargeted": "untargeted",
}

@dataclass
class StepPreview:
    """The predicted outcome of one step.

    Attributes:
        step_id: The step id.
        step_hash: The step's hash; for a fanned out step, the base hash its
            instance hashes derive from.
        held_by: Tiers holding the step. For a fanned out step, the tiers
            holding every instance.
        planned: One of :data:`PLANNED`.
        tier: The tier a load is served from, else None.
        checkpoint: One of :data:`CHECKPOINT`. For a sink, its marker.
        pinned: True when the step is a run target saved by this run only.
        recipe_checkpoint: The step's ``checkpoint`` as the recipe writes it.
        fanned_out: True for a mapped or swept step.
        instances: Instance count of a fanned out step, when known.
        instances_held: Tier to the number of instances it holds.
        instances_empty: Instances of a fanned out step known to hold no data:
            recorded in an empty instance index, or outside a time window by
            the span index.
        instances_held_data: Tier to the number of instances it holds that
            are not known to be empty.
        note: A short explanation, when there is one.
    """

    step_id: str
    step_hash: str
    held_by: list[str]
    planned: str
    tier: str | None = None
    checkpoint: str = "memory-only"
    pinned: bool = False
    recipe_checkpoint: str | None = None
    fanned_out: bool = False
    instances: int | None = None
    instances_held: dict[str, int] = field(default_factory=dict)
    instances_empty: int = 0
    instances_held_data: dict[str, int] = field(default_factory=dict)
    note: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return the preview as a JSON ready dict."""
        return {
            "step_id": self.step_id,
            "step_hash": self.step_hash,
            "held_by": list(self.held_by),
            "planned": self.planned,
            "tier": self.tier,
            "checkpoint": self.checkpoint,
            "pinned": self.pinned,
            "recipe_checkpoint": self.recipe_checkpoint,
            "fanned_out": self.fanned_out,
            "instances": self.instances,
            "instances_held": dict(self.instances_held),
            "instances_empty": self.instances_empty,
            "instances_held_data": dict(self.instances_held_data),
            "note": self.note,
        }


@dataclass
class PlanPreview:
    """The predicted outcome of a whole run, one row per step."""

    recipe: str
    version: str
    mode: str
    targets: list[str]
    force_steps: list[str]
    tiers: dict[str, str]
    write_tier: str | None
    steps: list[StepPreview]
    blockers: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def step(self, step_id: str) -> StepPreview:
        """Return one step's preview; raises ``KeyError`` when absent."""
        for preview in self.steps:
            if preview.step_id == step_id:
                return preview
        raise KeyError(step_id)

    def to_dict(self) -> dict[str, Any]:
        """Return the preview as a JSON ready dict."""
        return {
            "recipe": self.recipe,
            "version": self.version,
            "mode": self.mode,
            "targets": list(self.targets),
            "force_steps": list(self.force_steps),
            "tiers": dict(self.tiers),
            "write_tier": self.write_tier,
            "steps": [step.to_dict() for step in self.steps],
            "blockers": list(self.blockers),
            "warnings": list(self.warnings),
        }

    def format_text(self) -> str:
        """Render the preview as aligned text, one row per step."""
        header = f"Recipe: {self.recipe} (v{self.version})  mode: {self.mode}"
        if self.targets:
            header += f"  targets: {', '.join(self.targets)}"
        lines = [header]
        if self.tiers:
            tiers = ", ".join(f"{name}={root}" for name, root in self.tiers.items())
            lines.append(f"Tiers: {tiers}")
        else:
            lines.append("Tiers: none")
        rows = [("step", "hash", "held", "planned", "checkpoint", "instances")]
        notes: dict[int, str] = {}
        for step in self.steps:
            held = "".join(tier[0].upper() for tier in step.held_by) or "-"
            if step.instances is None:
                instances = "-"
            else:
                served = max(step.instances_held.values(), default=0)
                instances = f"{served}/{step.instances}"
            checkpoint = step.checkpoint + (" pinned" if step.pinned else "")
            rows.append(
                (
                    step.step_id,
                    step.step_hash[:12],
                    held,
                    step.planned,
                    checkpoint,
                    instances,
                )
            )
            if step.note:
                notes[len(rows) - 1] = step.note
        widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]) - 1)]
        for index, row in enumerate(rows):
            cells = [cell.ljust(width) for cell, width in zip(row, widths)]
            lines.append("  ".join([*cells, row[-1]]).rstrip())
            if index in notes:
                lines.append(f"    {notes[index]}")
        for warning in self.warnings:
            lines.append(f"warning: {warning}")
        if self.blockers:
            lines.append(blockers_note(self.blockers))
        return "\n".join(lines)


def plan_preview(
    dag: PipelineDAG,
    *,
    inputs: dict[str, Any] | None = None,
    targets: Iterable[str] | None = None,
    only: bool = False,
    force_steps: Iterable[str] = (),
    force: bool = False,
    regenerate: str = "auto",
    user_cache_dir: str | Path | None = None,
    survey_cache_dir: str | Path | None = None,
    outputs_dir: str | Path | None = None,
    checkpoint_mode: str | None = None,
    checkpoint_steps: Iterable[str] | None = None,
    checkpoint_format: str | None = None,
    pin_targets: bool = True,
    storage_options: dict[str, Any] | None = None,
    fingerprint_cache: MutableMapping[tuple[str, str], Any] | None = None,
    instance_probe_limit: int = 32,
    base_dir: str | Path | None = None,
) -> PlanPreview:
    """Predict, per step, what a run with these arguments would do.

    The arguments mean what they mean to :func:`api.execute`, and the run is
    planned with the user tier as the write tier. Raises
    :class:`~aa_recipe_manager.exceptions.UpstreamNotCachedError` when
    ``only`` cannot be satisfied: a step other than a target, or any instance
    of a mapped or swept one, would compute. A mapped step whose instances are
    not known until its source runs counts as not cached.

    Args:
        dag: The pipeline to preview.
        inputs: Pipeline input values.
        targets: Steps to run to.
        only: Run the targets alone.
        force_steps: Steps that recompute even when cached.
        force: Recompute every step.
        regenerate: Artifact regeneration mode.
        user_cache_dir: The user cache tier root.
        survey_cache_dir: The survey cache tier root.
        outputs_dir: The outputs directory, for artifact presence checks.
        checkpoint_mode: Checkpoint mode override.
        checkpoint_steps: Extra steps to checkpoint.
        checkpoint_format: Checkpoint format override.
        pin_targets: Checkpoint the targets, as a run does by default.
        storage_options: fsspec options for remote tiers and inputs.
        fingerprint_cache: Path fingerprints kept between calls.
        instance_probe_limit: Fanned out steps with more instances than this
            are counted from one listing of the step's cache directory per
            tier rather than probed instance by instance.
        base_dir: Directory that relative local paths are fingerprinted under
            (default: the working directory); the hashes do not depend on
            which.

    Returns:
        The :class:`PlanPreview`.
    """
    targets = tuple(targets or ())
    force_steps = tuple(force_steps or ())
    check_step_ids(dag, targets, "run target")
    check_step_ids(dag, force_steps, "force step")
    pins = set(checkpoint_steps or ())
    warnings: list[str] = []
    if targets and pin_targets:
        pins, pin_warnings = resolve_target_pins(
            dag, targets, pins, checkpoints_enabled=user_cache_dir is not None
        )
        warnings.extend(message for _step, message in pin_warnings)

    ctx = build_run_context(
        dag,
        inputs=inputs,
        user_cache_dir=user_cache_dir,
        force=force,
        regenerate=regenerate,
        outputs_dir=outputs_dir,
        checkpoint_mode=checkpoint_mode,
        checkpoint_steps=pins or None,
        checkpoint_format=checkpoint_format,
        storage_options=storage_options,
        survey_cache_dir=survey_cache_dir,
        targets=targets,
        force_steps=force_steps,
        only=only,
        fingerprint_cache=fingerprint_cache,
        base_dir=base_dir,
    )
    store = ctx.checkpoints
    hashes = ctx.step_hashes
    if store is None:
        warnings.append("no cache configured: every step computes")
        hashes = compute_step_fingerprints(
            dag,
            ctx.pipeline_inputs,
            storage_options=storage_options,
            path_fingerprint_cache=fingerprint_cache,
            base_dir=base_dir,
        ).hashes

    plan = plan_execution(
        dag,
        store,
        force=force,
        regenerate=regenerate,
        outputs_loc=ctx.outputs_loc,
        targets=targets,
        force_steps=force_steps,
    )

    # Pinned steps are the ones only the target pins put in the policy.
    pinned = set()
    if store is not None and targets and pin_targets:
        pinned = ctx.policy - resolve_checkpoint_policy(
            dag, mode=checkpoint_mode, extra_step_ids=checkpoint_steps
        )
    forced = set(dag.topological_order) if force else set(plan.forced)
    probe = Prober(store, instance_probe_limit)
    previews: dict[str, StepPreview] = {}

    chain_members: set[str] = set()
    for chain in group_mapped_chains(dag):
        chain_members.update(chain.member_ids)
        members = [m for m in chain.member_ids if m not in plan.untargeted]
        if members:
            previews.update(
                _chain_previews(
                    dag,
                    chain.source_ref,
                    members,
                    plan,
                    hashes,
                    forced,
                    probe,
                    ctx.input_values,
                )
            )
    if only:
        check_run_only(
            dag,
            targets,
            plan.must_run,
            fanned_out_missing=[
                sid for sid in chain_members
                if sid in previews and _may_compute(previews[sid])
            ],
        )

    plain = [
        sid for sid in dag.topological_order
        if sid not in chain_members and sid not in plan.untargeted
    ]
    held = probe.held(dag, plain)
    for step_id in dag.topological_order:
        if step_id in plan.untargeted:
            previews[step_id] = _plain_preview(step_id, hashes, "untargeted", None, [])
            continue
        if step_id in chain_members:
            continue
        tier = None
        if step_id in plan.pruned:
            planned = "pruned"
        elif step_id in plan.marker_hits:
            planned, tier = "marker", USER_TIER
        elif step_id in plan.loadable:
            tier = store.hit_tier(step_id) or held[step_id][0]
            planned = f"load-{tier}"
        else:
            planned = "compute"
        previews[step_id] = _plain_preview(
            step_id, hashes, planned, tier, held[step_id]
        )

    steps = []
    for step_id in dag.topological_order:
        preview = previews[step_id]
        node = dag.nodes[step_id]
        is_side_effect = node.spec.sink or not node.spec.outputs
        preview.recipe_checkpoint = node.step.checkpoint
        preview.fanned_out = node.is_mapped or node.is_swept
        preview.pinned = step_id in pinned
        reason = _recompute_reason(
            node, step_id, force, set(force_steps), plan.forced, regenerate
        )
        if preview.held_by and preview.planned == "compute" and reason:
            preview.note = "; ".join(filter(None, [preview.note, reason]))
        if preview.held_by:
            preview.checkpoint = "saved"
        elif preview.planned in ("compute", "unknown") and store is not None and (
            is_side_effect or step_id in ctx.policy
        ):
            preview.checkpoint = "will-save"
        else:
            preview.checkpoint = "memory-only"
        steps.append(preview)

    return PlanPreview(
        recipe=dag.recipe.name,
        version=dag.recipe.version,
        mode="only" if only else "to" if targets else "all",
        targets=list(targets),
        force_steps=sorted(force_steps),
        tiers=store.tier_roots() if store is not None else {},
        write_tier=store.write_tier if store is not None else None,
        steps=steps,
        blockers=resume_blockers(plan, ctx.policy),
        warnings=warnings,
    )


def survey_hits_lost(before: PlanPreview, after: PlanPreview) -> list[str]:
    """Steps held by the survey tier before an edit and not after it.

    Args:
        before: The preview before the edit.
        after: The preview after the edit.

    Returns:
        The step ids, in the order of ``before``.
    """
    held_after = {step.step_id: step.held_by for step in after.steps}
    return [
        step.step_id
        for step in before.steps
        if SURVEY_TIER in step.held_by
        and SURVEY_TIER not in held_after.get(step.step_id, [])
    ]


def _recompute_reason(
    node: Any,
    step_id: str,
    force: bool,
    force_steps: set[str],
    forced: set[str],
    regenerate: str,
) -> str | None:
    """Why a step that a tier holds computes anyway, when there is a reason."""
    if force:
        return "recomputes: the run is forced"
    if step_id in force_steps:
        return "recomputes: forced by --force-step"
    if step_id in forced:
        return "recomputes: an upstream step is forced"
    is_side_effect = node.spec.sink or not node.spec.outputs
    if regenerate == "all" or (regenerate == "sinks" and is_side_effect):
        return f"recomputes: --regenerate {regenerate}"
    if regenerate != "off" and node.step.regenerate in ("always", "if-missing"):
        return f"recomputes: regenerate: {node.step.regenerate}"
    return None


def _may_compute(preview: StepPreview) -> bool:
    """Whether a fanned out step computes an instance, or may.

    A step whose instances are not known before its source runs may compute
    any of them, so a run only counts it as not cached.
    """
    if preview.planned == "unknown":
        return True
    return preview.planned == "compute" and preview.instances != 0


def _plain_preview(
    step_id: str,
    hashes: dict[str, str],
    planned: str,
    tier: str | None,
    held_by: list[str],
) -> StepPreview:
    return StepPreview(
        step_id=step_id,
        step_hash=hashes.get(step_id, ""),
        held_by=list(held_by),
        planned=planned,
        tier=tier,
    )


class Prober:
    """Ask the cache tiers what they hold, in parallel for remote tiers."""

    def __init__(self, store: TieredCheckpointStore | None, limit: int) -> None:
        self.store = store
        self.limit = limit
        self.tiers = [] if store is None else list(store.tier_roots())
        self.remote = store is not None and any(
            not store.manager(tier).location.is_local for tier in self.tiers
        )
        #: Per step and tier, the instances the tier's empty instance index
        #: holds and no entry does, as :meth:`instance_addresses` found them.
        self.recorded: dict[str, dict[str, list[bool]]] = {}

    def map(self, fn: Callable[[Any], Any], items: list[Any]) -> list[Any]:
        return probe_map(fn, items, self.remote)

    def held(self, dag: PipelineDAG, step_ids: list[str]) -> dict[str, list[str]]:
        """Tiers holding each plain step (its marker, for a side effect step)."""
        if self.store is None:
            return {step_id: [] for step_id in step_ids}
        store = self.store

        def one(step_id: str) -> list[str]:
            node = dag.nodes[step_id]
            if node.spec.sink or not node.spec.outputs:
                return store.tiers_with_marker(step_id)
            return store.tiers_holding(step_id)

        return dict(zip(step_ids, self.map(one, step_ids)))

    def instances_held(
        self, step_id: str, instance_hashes: list[str]
    ) -> tuple[dict[str, list[bool]], bool]:
        """Per tier, whether each instance is held, and whether it was listed.

        Up to ``limit`` instances are probed one by one. Beyond that one
        listing per tier is matched against the hash keys, which is a
        prediction: an interrupted write also leaves a key.
        """
        store = self.store
        if len(instance_hashes) <= self.limit:
            pairs = [(t, h) for t in self.tiers for h in instance_hashes]
            found = self.map(
                lambda pair: store.manager(pair[0]).has_checkpoint(
                    step_id, instance_hash=pair[1]
                ),
                pairs,
            )
            n = len(instance_hashes)
            return (
                {t: found[i * n:(i + 1) * n] for i, t in enumerate(self.tiers)},
                False,
            )
        keys = self.map(
            lambda tier: store.manager(tier).entry_keys(step_id), self.tiers
        )
        return (
            {
                tier: [
                    entry_dir_parts(step_id, h)[1] in tier_keys
                    for h in instance_hashes
                ]
                for tier, tier_keys in zip(self.tiers, keys)
            },
            True,
        )

    def instance_addresses(
        self, step_id: str, base_hash: str, discriminators: list[dict[str, Any]]
    ) -> tuple[list[str], dict[str, list[bool]], bool]:
        """Each instance's address, and what :meth:`instances_held` says of it.

        An instance a tier's empty instance index records counts as held by
        that tier (see ``executor/empties.py``); ``self.recorded`` says which.

        An instance no tier holds at the address derived from ``base_hash``
        takes the one derived from the step's earlier-rule hash when a tier
        holds that and no run recorded it at another hash (see
        :func:`choose_instance_address` and
        ``TieredCheckpointStore.aliased_elsewhere``).

        Returns:
            The addresses in fan out order, then the two values of
            :meth:`instances_held` for them.
        """
        addresses = [derive_instance_hash(base_hash, d) for d in discriminators]
        held, listed = self.instances_held(step_id, addresses)
        marks = {tier: [False] * len(addresses) for tier in self.tiers}
        self.recorded[step_id] = marks
        for tier, empty in self.store.empty_instances(step_id, base_hash).items():
            for i, address in enumerate(addresses):
                if tier in held and address in empty and not held[tier][i]:
                    held[tier][i] = marks[tier][i] = True
        legacy_base = self.store.legacy_hashes.get(step_id)
        missing = [
            i
            for i in range(len(addresses))
            if not any(held[tier][i] for tier in self.tiers)
        ]
        if legacy_base is None or legacy_base == base_hash or not missing:
            return addresses, held, listed
        earlier = [
            derive_instance_hash(legacy_base, discriminators[i]) for i in missing
        ]
        earlier_held, earlier_listed = self.instances_held(step_id, earlier)
        for at, i in enumerate(missing):
            found = any(
                earlier_held[tier][at] for tier in self.tiers
            ) and not self.store.aliased_elsewhere(step_id, earlier[at], addresses[i])
            chosen = choose_instance_address(addresses[i], earlier[at], False, found)
            if chosen != addresses[i]:
                addresses[i] = chosen
                for tier in self.tiers:
                    held[tier][i] = earlier_held[tier][at]
        return addresses, held, listed or earlier_listed


def map_source_items(
    dag: PipelineDAG, source_ref: str, store: TieredCheckpointStore | None
) -> list[Any] | None:
    """The cached fan out source as a list, or None when it is not known."""
    parsed = parse_ref(source_ref)
    if parsed is None or store is None:
        return None
    try:
        value = _saved_json(dag, store, *parsed)
    except KeyError:
        return None
    return value if isinstance(value, list) else [value]


def source_label(source_ref: str) -> str:
    """The step a ``map_over`` reference names, for messages."""
    return (parse_ref(source_ref) or (source_ref,))[0]


def chain_instances(
    dag: PipelineDAG,
    source_ref: str | None,
    members: list[str],
    store: TieredCheckpointStore | None,
) -> list[tuple[Any, dict[str, Any] | None]] | None:
    """Each instance's ``(item, sweep combination)`` for one chain, in order.

    Built as the run builds them: one per mapped item, times one per sweep
    combination of the chain's swept member. The item is None for a sweep.

    Args:
        dag: The pipeline.
        source_ref: The chain's ``map_over`` reference, or None for a sweep.
        members: The chain members to consider.
        store: The cache tiers the fan out source is read from.

    Returns:
        The instances, or None when the fan out source is not cached.
    """
    if source_ref is not None:
        items = map_source_items(dag, source_ref, store)
        if items is None:
            return None
    else:
        items = [None]
    swept = [dag.nodes[m] for m in members if dag.nodes[m].is_swept]
    combos: list[dict[str, Any] | None] = (
        list(expand_sweep(swept[0].sweep_declaration)) if swept else [None]
    )
    return [(item, combo) for item in items for combo in combos]


def chain_discriminators(
    dag: PipelineDAG,
    source_ref: str | None,
    members: list[str],
    store: TieredCheckpointStore | None,
) -> list[dict[str, Any]] | None:
    """Each instance's discriminator for one mapped or swept chain, in order.

    See :func:`chain_instances`; None when the fan out source is not cached.
    """
    instances = chain_instances(dag, source_ref, members, store)
    if instances is None:
        return None
    return [
        _discriminator(index, item, combo, source_ref is not None)
        for index, (item, combo) in enumerate(instances)
    ]


def _discriminator(
    index: int, item: Any, combo: dict[str, Any] | None, mapped: bool
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"index": index, "param_overrides": combo}
    if mapped:
        kwargs["item"] = item
    return instance_discriminator(**kwargs)


class _SavedReads:
    """Saved JSON outputs of plain steps, as a span precheck's params read them.

    A preview runs nothing, so a param that references another step resolves
    only when that step's output is a saved JSON value; anything else raises
    KeyError, and the precheck is not asked.
    """

    def __init__(self, dag: PipelineDAG, store: TieredCheckpointStore) -> None:
        self._dag = dag
        self._store = store
        self._values: dict[tuple[str, str], Any] = {}

    def has_step(self, step_id: str) -> bool:
        return step_id in self._dag.nodes

    def get(self, step_id: str, output_name: str) -> Any:
        key = (step_id, output_name)
        if key not in self._values:
            try:
                self._values[key] = _saved_json(
                    self._dag, self._store, step_id, output_name
                )
            except Exception as exc:
                self._values[key] = KeyError(f"{step_id}.{output_name}: {exc}")
        value = self._values[key]
        if isinstance(value, KeyError):
            raise value
        return value

    def step_outputs(self, step_id: str) -> dict[str, Any]:
        raise KeyError(step_id)


def _saved_json(
    dag: PipelineDAG, store: TieredCheckpointStore, step_id: str, output: str
) -> Any:
    """A plain step's saved JSON output; KeyError when there is none."""
    node = dag.nodes.get(step_id)
    if node is None or node.is_mapped or node.is_swept:
        raise KeyError(step_id)
    holding = store.tiers_holding(step_id)
    if not holding:
        raise KeyError(step_id)
    manager = store.manager(holding[0])
    meta = manager.read_meta(step_id)
    entry = (meta.outputs if meta is not None else {}).get(output)
    if entry is None or entry.get("format") != "json":
        raise KeyError(f"{step_id}.{output}")
    return manager.load(step_id)[output]


def _outside_windows(
    dag: PipelineDAG,
    members: list[str],
    instances: list[tuple[Any, dict[str, Any] | None]],
    addresses: dict[str, list[str]],
    held: dict[str, dict[str, list[bool]]],
    hashes: dict[str, str],
    forced: set[str],
    store: TieredCheckpointStore,
    input_values: dict[str, Any],
) -> list[set[str]]:
    """Per instance, the members the span index shows to be empty.

    The run's span precheck (``PipelineRunner._with_span_index``), asked of
    the span the index records for the checkpoint a read of the input would
    find. Any doubt leaves the instance out.
    """
    found: list[set[str]] = [set() for _ in instances]
    reads = _SavedReads(dag, store)
    for mid, (source, output) in precheck_inputs(members, dag).items():
        if mid in forced or source in forced or source not in addresses:
            continue
        path = dag.nodes[mid].implementation.span_precheck.callable_path
        try:
            precheck = import_callable(path)
        except Exception:
            continue
        spans = {
            tier: read_span_index(store.manager(tier).location, source, hashes[source])
            for tier in store.read_order
        }
        for i, (item, combo) in enumerate(instances):
            tier = next((t for t in store.read_order if held[source][t][i]), None)
            entry = spans[tier].get(addresses[source][i]) if tier else None
            span = entry.get(output) if isinstance(entry, dict) else None
            if not isinstance(span, dict):
                continue
            try:
                context = _ElementContext(reads, item=item)
                kwargs = param_kwargs(dag.nodes[mid], context, input_values, combo)
                if precheck(span, **kwargs) is True:
                    found[i].add(mid)
            except Exception:
                continue
    return found


def _known_empty(
    dag: PipelineDAG,
    members: list[str],
    recorded: dict[str, dict[str, list[bool]]],
    outside: list[set[str]],
) -> list[set[str]]:
    """Per instance, the members known to hold no data.

    Members an empty instance index records and members outside a time window,
    and every member that reads one of them as its data
    (:func:`certainly_empty`).
    """
    known: dict[frozenset[str], set[str]] = {}
    result = []
    for i, window in enumerate(outside):
        seeds = set(window)
        for mid in members:
            if any(marks[i] for marks in recorded.get(mid, {}).values()):
                seeds.add(mid)
        key = frozenset(seeds)
        if key not in known:
            known[key] = certainly_empty(members, dag, key)
        result.append(known[key])
    return result


# Former private names, kept for existing imports.
_Prober = Prober
_map_source_items = map_source_items


def _chain_previews(
    dag: PipelineDAG,
    source_ref: str | None,
    members: list[str],
    plan: Any,
    hashes: dict[str, str],
    forced: set[str],
    probe: Prober,
    input_values: dict[str, Any],
) -> dict[str, StepPreview]:
    """Predict the members of one mapped or swept chain, instance by instance.

    ``members`` are the chain's members inside the run's target ancestry. As
    in the run, the ones the plan pruned do not run; their holdings are still
    counted so the held column means the same for every step.
    """
    store = probe.store
    active = [m for m in members if m not in plan.pruned]

    def planned_alone(mid: str, otherwise: str) -> str:
        return "pruned" if mid in plan.pruned else otherwise

    if store is None:
        return {
            mid: StepPreview(
                step_id=mid,
                step_hash=hashes.get(mid, ""),
                held_by=[],
                planned=planned_alone(mid, "compute"),
            )
            for mid in members
        }
    instances = chain_instances(dag, source_ref, members, store)
    if instances is None:
        src = source_label(source_ref)
        return {
            mid: StepPreview(
                step_id=mid,
                step_hash=hashes.get(mid, ""),
                held_by=[],
                planned=planned_alone(mid, "unknown"),
                note=f"instances are known once {src} has run",
            )
            for mid in members
        }
    n = len(instances)
    discriminators = [
        _discriminator(index, item, combo, source_ref is not None)
        for index, (item, combo) in enumerate(instances)
    ]

    # held[mid][tier][i]: whether ``tier`` holds instance i of ``mid``.
    held: dict[str, dict[str, list[bool]]] = {}
    addresses: dict[str, list[str]] = {}
    listed: set[str] = set()
    for mid in members:
        node = dag.nodes[mid]
        if not instance_cache_readable(node, hashes.get(mid)):
            held[mid] = {tier: [False] * n for tier in probe.tiers}
            continue
        addresses[mid], held[mid], was_listed = probe.instance_addresses(
            mid, hashes[mid], discriminators
        )
        if was_listed:
            listed.add(mid)
    outside = _outside_windows(
        dag, members, instances, addresses, held, hashes, forced, store, input_values
    )
    empty = _known_empty(dag, members, probe.recorded, outside)

    read_order = store.read_order
    read_outside = running_readers(active, dag, plan.must_run)
    stats = {mid: {"computed": 0, "cached": 0, "skipped": 0} for mid in members}
    user_served = {mid: False for mid in members}
    for i in range(n):
        cached = {
            mid for mid in active
            if mid not in forced and any(held[mid][t][i] for t in read_order)
        }
        skipped = (
            skippable_members(active, dag, cached, read_outside) if active else set()
        )
        for mid in active:
            if mid in skipped:
                stats[mid]["skipped"] += 1
            elif mid in cached:
                stats[mid]["cached"] += 1
                if USER_TIER in read_order and held[mid][USER_TIER][i]:
                    user_served[mid] = True
            else:
                stats[mid]["computed"] += 1

    previews = {}
    for mid in members:
        counts = {tier: sum(held[mid][tier]) for tier in probe.tiers}
        computed, hits, skipped = (
            stats[mid]["computed"],
            stats[mid]["cached"],
            stats[mid]["skipped"],
        )
        tier = None
        note = None
        if mid in plan.pruned:
            planned = "pruned"
        elif computed == 0 and hits:
            tier = USER_TIER if user_served[mid] else SURVEY_TIER
            planned = f"load-{tier}"
        elif computed == 0 and skipped:
            planned = "skipped"
        else:
            planned = "compute"
            if hits:
                note = f"{hits} of {n} instances cached"
        if mid in listed:
            note = "; ".join(filter(None, [note, "predicted from the cache listing"]))
        with_data = [i for i in range(n) if mid not in empty[i]]
        previews[mid] = StepPreview(
            step_id=mid,
            step_hash=hashes.get(mid, ""),
            held_by=[t for t in probe.tiers if n and counts[t] == n],
            planned=planned,
            tier=tier,
            instances=n,
            instances_held=counts,
            instances_empty=n - len(with_data),
            instances_held_data={
                t: sum(held[mid][t][i] for i in with_data) for t in probe.tiers
            },
            note=note,
        )
    return previews
