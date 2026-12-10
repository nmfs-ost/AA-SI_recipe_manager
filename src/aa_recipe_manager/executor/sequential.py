# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""SequentialExecutor: default in-process executor with checkpointing."""

from __future__ import annotations

import gc
import io
import json
import logging
import os
import time
import traceback
import warnings
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from aa_recipe_manager.events import EventEmitter
from aa_recipe_manager.executor.base import (
    ExecutionResult,
    NullProgressCallback,
    ProgressCallback,
)
from aa_recipe_manager.executor.checkpoint import (
    check_step_ids,
    plan_execution,
    resolve_target_pins,
)
from aa_recipe_manager.executor.engine.backends.inline import InlineBackend
from aa_recipe_manager.executor.engine.context import (
    build_run_context,
    migrate_earlier_entries,
    publish_curated_provenance,
)
from aa_recipe_manager.executor.engine.logcapture import install_router
from aa_recipe_manager.executor.engine.mplbackend import preserve_backend
from aa_recipe_manager.executor.engine.runner import PipelineRunner
from aa_recipe_manager.executor.invocation import RuntimeContext
from aa_recipe_manager.fsutil import rmtree
from aa_recipe_manager.storage import StorageLocation

if TYPE_CHECKING:
    from aa_recipe_manager.events import CancelToken, EventSink
    from aa_recipe_manager.executor.tiered import TieredCheckpointStore
    from aa_recipe_manager.model.types import (
        CheckpointFormat,
        CheckpointMode,
        PipelineDAG,
    )


logger = logging.getLogger(__name__)

LOGS_DIR = "logs"
STANDARD_OUT_FILENAME = "standard_out.txt"
MANIFEST_FILENAME = "manifest.json"
_LOG_DESTINATIONS = ("file", "console", "both")


class _Tee:
    """Write to several text streams at once (None streams are ignored).

    Every write is flushed. A long run that is interrupted — Ctrl-C, an OOM
    kill, a closed terminal — otherwise loses the last (up to 8 KB) buffered
    block, which is exactly the part naming the step that was running when it
    died. Step-level output is low-frequency, so the flush costs nothing.
    """

    def __init__(self, *streams: Any) -> None:
        self._streams = [s for s in streams if s is not None]

    def write(self, data: str) -> int:
        for stream in self._streams:
            try:
                stream.write(data)
                stream.flush()
            except Exception:  # a closed/detached stream must not kill the run
                pass
        return len(data)

    def flush(self) -> None:
        for stream in self._streams:
            try:
                stream.flush()
            except Exception:
                pass


_TEMP_DIR_CLEANUP_RETRIES = 5
_TEMP_DIR_CLEANUP_BASE_DELAY = 0.25


def _with_cached_raw_list_sources(
    dag: PipelineDAG,
    outputs: dict[str, dict[str, Any]],
    checkpoints: Any,
) -> dict[str, dict[str, Any]]:
    """Outputs plus the checkpointed raw-list source steps a cached run pruned.

    A fully cached run never loads the step that produced the file list, so its
    outputs hold nothing to harvest. Loading is best effort: provenance capture
    must not fail a run that has already finished.
    """
    from aa_recipe_manager.provenance.recorder import raw_list_source_step_ids

    if checkpoints is None:
        return outputs
    merged = dict(outputs)
    for step_id in raw_list_source_step_ids(dag):
        if step_id in merged:
            continue
        try:
            if checkpoints.has_checkpoint(step_id):
                merged[step_id] = checkpoints.load(step_id)
        except Exception:
            logger.debug("could not load %s for raw input provenance", step_id, exc_info=True)
    return merged


def _is_transient_windows_lock(exc: OSError) -> bool:
    """Return True for the common transient Windows file-lock error."""
    return isinstance(exc, PermissionError) and getattr(exc, "winerror", None) == 32


def _error_text(error: BaseException) -> str:
    """The exception's message, or a placeholder when it cannot be printed."""
    try:
        return str(error)
    except Exception:
        return f"<unprintable {type(error).__name__}>"


class SequentialExecutor:
    """Run a PipelineDAG's steps one at a time in topological order.

    The run loop lives in :class:`~aa_recipe_manager.executor.engine.runner.
    PipelineRunner`; this class supplies the default in-process scheduling
    backend and the surrounding run scaffolding (logging, manifest, cleanup).
    Distributed executors subclass it and override :meth:`_make_backend`, so
    they inherit that scaffolding unchanged.
    """

    def _make_backend(self):
        """Return the scheduling backend this executor drives."""
        return InlineBackend()

    def execute(
        self,
        dag: PipelineDAG,
        inputs: dict[str, Any] | None = None,
        user_cache_dir: str | Path | None = None,
        *,
        force: bool = False,
        no_checkpoints: bool = False,
        skip_sinks: bool = False,
        regenerate: str = "auto",
        outputs_dir: str | Path | None = None,
        temp_dir: str | Path | None = None,
        log_destination: str = "file",
        checkpoint_mode: CheckpointMode | str | None = None,
        checkpoint_steps: Iterable[str] | None = None,
        checkpoint_format: CheckpointFormat | str | None = None,
        storage_options: dict[str, Any] | None = None,
        survey_cache_dir: str | Path | None = None,
        cache_write_tier: str = "user",
        progress: ProgressCallback | None = None,
        keep_temp: bool = False,
        targets: Iterable[str] | None = None,
        only: bool = False,
        force_steps: Iterable[str] = (),
        pin_targets: bool = True,
        events: EventSink | None = None,
        recipe_path: str | Path | None = None,
        cancel: CancelToken | None = None,
        use_span_index: bool = True,
    ) -> ExecutionResult:
        from aa_recipe_manager.provenance.recorder import (
            ProvenanceRecorder,
            build_raw_inputs_record,
            raw_file_list_step_ids,
        )

        # Wall clock for the whole run, started before the cache/context setup so
        # the reported total is what the user actually waited for.
        run_start = time.perf_counter()
        emitter = EventEmitter(events)

        targets = tuple(targets or ())
        force_steps = tuple(force_steps or ())
        pin_warnings: list[tuple[str | None, str]] = []
        log_file_handle = None
        # Everything that can fail before the run proper is checked here, so a
        # typo in a target fails before a manifest, log or provenance file is
        # written, and still ends the event stream with run_finished.
        try:
            if log_destination not in _LOG_DESTINATIONS:
                raise ValueError(
                    f"log_destination must be one of {_LOG_DESTINATIONS}, "
                    f"got {log_destination!r}"
                )
            checkpoints_enabled = user_cache_dir is not None and not no_checkpoints
            check_step_ids(dag, targets, "run target")
            check_step_ids(dag, force_steps, "force step")
            if only and not targets:
                raise ValueError("run only needs at least one target")
            if targets and pin_targets:
                checkpoint_steps, pin_warnings = resolve_target_pins(
                    dag,
                    targets,
                    checkpoint_steps,
                    checkpoints_enabled=checkpoints_enabled,
                )
                checkpoint_steps = checkpoint_steps or None

            ctx = build_run_context(
                dag,
                inputs=inputs,
                user_cache_dir=user_cache_dir,
                force=force,
                no_checkpoints=no_checkpoints,
                skip_sinks=skip_sinks,
                regenerate=regenerate,
                outputs_dir=outputs_dir,
                temp_dir=temp_dir,
                checkpoint_mode=checkpoint_mode,
                checkpoint_steps=checkpoint_steps,
                checkpoint_format=checkpoint_format,
                storage_options=storage_options,
                survey_cache_dir=survey_cache_dir,
                cache_write_tier=cache_write_tier,
                targets=targets,
                force_steps=force_steps,
                only=only,
                use_span_index=use_span_index,
                publish_provenance=False,
            )
            # Planned before anything is written, so a refused run (run only
            # with a parent not cached) leaves no manifest, log or provenance.
            plan = plan_execution(
                dag,
                ctx.checkpoints,
                force=force,
                regenerate=regenerate,
                outputs_loc=ctx.outputs_loc,
                targets=targets,
                force_steps=force_steps,
                only=only,
            )
            publish_curated_provenance(ctx)
            migrate_earlier_entries(ctx)

            pipeline_inputs = ctx.pipeline_inputs
            runtime = RuntimeContext(store=ctx.checkpoints)
            progress = progress or NullProgressCallback()

            run_id = ctx.run_id
            checkpoints = ctx.checkpoints
            resolved_user_cache_dir = ctx.output_loc

            result = ExecutionResult(
                user_cache_dir=None
                if resolved_user_cache_dir is None
                else resolved_user_cache_dir.as_context_value()
            )
            result.run_id = run_id
            result.targets = targets
            result.mode = "only" if only else "to" if targets else "all"
            emitter.run_id = run_id
            for _step_id, message in pin_warnings:
                result.logs.append(f"warning: {message}")

            # User-facing outputs (images, logs) live in a separate tree from
            # the checkpoint cache. Figures are written to ``<outputs>/images``
            # (via the execution context's ``artifacts_dir``) and per-step
            # stdout/stderr to ``<outputs>/logs/standard_out.txt``.
            resolved_outputs_loc = ctx.outputs_loc
            result.outputs_dir = (
                None
                if resolved_outputs_loc is None
                else resolved_outputs_loc.as_context_value()
            )
            resolved_temp_loc = ctx.temp_loc

            log_buffer = io.StringIO()
            # A local outputs dir streams to standard_out.txt during the run.
            # Object stores cannot append, so a remote outputs dir instead
            # uploads the full buffer once in the finally block (see below);
            # the buffer always captures the text regardless of destination.
            remote_log_loc: StorageLocation | None = None
            want_log_file = (
                resolved_outputs_loc is not None
                and log_destination in ("file", "both")
            )
            if want_log_file and resolved_outputs_loc.is_local:
                logs_loc = resolved_outputs_loc / LOGS_DIR
                logs_loc.mkdir()
                log_loc = logs_loc / STANDARD_OUT_FILENAME
                log_file_handle = open(
                    log_loc.as_local_path(), "w", encoding="utf-8"
                )
                result.log_file = log_loc.as_context_value()
            elif want_log_file:
                remote_log_loc = (
                    resolved_outputs_loc / LOGS_DIR / STANDARD_OUT_FILENAME
                )
                result.log_file = remote_log_loc
            log_sink = _Tee(log_buffer, log_file_handle)
        except BaseException as exc:
            if log_file_handle is not None:
                log_file_handle.close()
            self._emit_run_finished(
                emitter,
                status="failed",
                seconds=time.perf_counter() - run_start,
                result=ExecutionResult(),
                error=exc,
            )
            raise

        run_started_at = datetime.now(timezone.utc).isoformat()
        status = "completed"
        error: BaseException | None = None
        try:
            # Thread-routed stdout/stderr for the whole run: concurrent tasks each
            # capture their own output instead of fighting over the global stream
            # (see engine/logcapture.py). A no-op for a single-threaded run.
            # ``preserve_backend`` hands the caller's matplotlib backend back
            # afterwards, so an in-process API call does not lose it to the
            # headless backend plotting ops select.
            with preserve_backend(), install_router():
                PipelineRunner(self._make_backend()).run(
                    ctx=ctx,
                    result=result,
                    runtime=runtime,
                    progress=progress,
                    log_sink=log_sink,
                    events=emitter,
                    cancel=cancel,
                    recipe_path=None if recipe_path is None else str(recipe_path),
                    warnings=pin_warnings,
                    plan=plan,
                )
            status = result.status
            # Warn-only: compare this environment to the curated provenance
            # of any survey-tier hits. Never blocks or downgrades a hit.
            self._check_curated_environment(
                dag=dag, result=result, store=checkpoints
            )
        except BaseException as exc:
            status = "failed"
            error = exc
            # A failing step reports itself, but an error between steps has
            # nothing else that puts it in the log.
            log_sink.write(
                f"\n=== run FAILED: {type(exc).__name__}: {_error_text(exc)} ===\n"
                f"{''.join(traceback.format_tb(exc.__traceback__))}"
            )
            raise
        finally:
            # Scratch cleanup runs before the log is closed and uploaded so a
            # cleanup warning still reaches standard_out.txt and the bucket.
            # The log lives under outputs_dir, never under temp_dir, so nothing
            # here depends on the handle being closed first.
            if keep_temp:
                # Diagnostic: leave the run-scoped scratch (per-file zarr
                # intermediates, etc.) in place so a slow step can be profiled
                # against real inputs after the run.
                if resolved_temp_loc is not None:
                    result.logs.append(f"kept temp dir: {resolved_temp_loc}")
            else:
                try:
                    self._cleanup_temp_dir(resolved_temp_loc)
                except Exception as exc:  # never mask the run's own error
                    # Scratch left on disk is a warning, never a run outcome.
                    # Raising here replaces whatever the run was already
                    # failing with, which is how a cleanup permission error
                    # can stand in for the step error that caused it.
                    warning = (
                        f"warning: failed to remove temp dir "
                        f"{resolved_temp_loc}: {type(exc).__name__}: {exc}"
                    )
                    result.logs.append(warning)
                    log_sink.write(f"{warning}\n")
            if log_file_handle is not None:
                log_file_handle.close()
            # Upload the full captured log to a remote outputs dir once (object
            # stores cannot append). Runs on failure too, so failed-run logs
            # still land in the bucket. A hard process kill loses the remote log.
            if remote_log_loc is not None:
                try:
                    remote_log_loc.parent.mkdir()
                    remote_log_loc.write_text(log_buffer.getvalue())
                except Exception:  # never mask the original error
                    pass
            result.elapsed_seconds = time.perf_counter() - run_start
            # Best-effort run manifest (written on failure too, status="failed").
            self._write_manifest(
                dag=dag,
                result=result,
                store=checkpoints,
                outputs_loc=resolved_outputs_loc,
                status=status,
                started_at=run_started_at,
                write_tier=cache_write_tier,
                force_steps=force_steps,
                error=error,
            )
            if emitter.failed is not None:
                result.logs.append(f"warning: event sink failed: {emitter.failed}")
            self._emit_run_finished(
                emitter,
                status=status,
                seconds=result.elapsed_seconds,
                result=result,
                error=error,
            )

        result.console_log = log_buffer.getvalue()
        # Prefer the raw-file list stamped on checkpoints this run hit or wrote:
        # authoritative {name,size} from the producing run, and the path that
        # carries a survey run's raw files into a user run extending its cache.
        # Fall back to a fresh harvest from this run's outputs when nothing was
        # checkpointed (e.g. no_checkpoints).
        raw_record: Any = None
        if checkpoints is not None:
            recovered = checkpoints.recovered_raw_inputs(raw_file_list_step_ids(dag))
            if recovered is not None:
                from aa_recipe_manager.model.types import RawInputsRecord

                raw_record = RawInputsRecord.model_validate(recovered)
        if raw_record is None:
            raw_record = build_raw_inputs_record(
                dag,
                _with_cached_raw_list_sources(dag, result.outputs, checkpoints),
                ctx.input_values,
                storage_options,
                run_id=run_id,
            )
        result.provenance = ProvenanceRecorder.capture(
            dag, inputs=pipeline_inputs or None, raw_inputs=raw_record
        )
        return result

    @staticmethod
    def _emit_run_finished(
        emitter: EventEmitter,
        *,
        status: str,
        seconds: float,
        result: ExecutionResult,
        error: BaseException | None,
    ) -> None:
        """Emit the closing ``run_finished`` event."""
        message = None if error is None else _error_text(error)
        emitter.emit(
            "run_finished",
            status=status,
            seconds=seconds,
            manifest=None
            if result.manifest_file is None
            else str(result.manifest_file),
            executed=list(result.executed_steps),
            skipped=list(result.skipped_steps),
            pruned=list(result.pruned_steps),
            untargeted=list(result.untargeted_steps),
            error_type=None if error is None else type(error).__name__,
            message=message,
        )

    @staticmethod
    def _check_curated_environment(
        *,
        dag: PipelineDAG,
        result: ExecutionResult,
        store: TieredCheckpointStore | None,
    ) -> None:
        """Diff the live environment against curated provenance (warn-only).

        Runs once per distinct provenance ref found on this run's survey-tier
        hits. Prominent mismatches (packages implementing this recipe's ops)
        are surfaced as ``RuntimeWarning``; everything lands in the result and
        the manifest. A missing/unreadable provenance file is a soft warning,
        never an error — the cache hits themselves are unaffected either way.
        """
        if store is None:
            return
        refs = store.survey_hit_provenance_refs()
        if not refs:
            return
        from aa_recipe_manager.provenance.env_check import (
            check_environment_against_provenance,
        )

        survey_root = store.survey_root()
        for ref in sorted(refs):
            prov_loc = survey_root / ref
            try:
                provenance = json.loads(prov_loc.read_text())
            except Exception:
                message = (
                    f"curated provenance file {prov_loc} could not be read; "
                    "skipping the environment check for its cache hits"
                )
                warnings.warn(message, RuntimeWarning, stacklevel=2)
                result.logs.append(f"warning: {message}")
                continue
            for mismatch in check_environment_against_provenance(provenance, dag):
                mismatch.provenance_ref = ref
                result.environment_mismatches.append(mismatch.to_dict())
                line = (
                    f"environment differs from curated run ({ref}): "
                    f"{mismatch.package} curated="
                    f"{mismatch.curated_version} local={mismatch.local_version}"
                )
                if mismatch.severity == "prominent":
                    warnings.warn(
                        f"survey-cache hits were produced with a different "
                        f"version of an op-implementing package — "
                        f"{mismatch.package}: curated "
                        f"{mismatch.curated_version}, local "
                        f"{mismatch.local_version} (results are reused "
                        "anyway; recreate the curated environment from "
                        f"{ref} for exact reproduction)",
                        RuntimeWarning,
                        stacklevel=2,
                    )
                    result.logs.append(f"warning: {line}")
                else:
                    result.logs.append(f"note: {line}")

    @staticmethod
    def _write_manifest(
        *,
        dag: PipelineDAG,
        result: ExecutionResult,
        store: TieredCheckpointStore | None,
        outputs_loc: StorageLocation | None,
        status: str,
        started_at: str,
        write_tier: str,
        force_steps: Iterable[str] = (),
        error: BaseException | None = None,
    ) -> None:
        """Write the per-run ``manifest.json`` into the outputs directory.

        The manifest answers "where is my product?" definitively without
        copying anything: per-step disposition (computed / hit user cache /
        hit survey cache / pruned / marker), absolute artifact URIs, and
        timings. A failed run's manifest also has an ``error`` entry: its type,
        message and, when a step raised it, the step. Best-effort — a
        manifest failure never masks the run's own outcome.
        """
        if outputs_loc is None:
            return
        hints = dag.recipe.execution
        manifest = {
            "schema_version": 1,
            "run_id": result.run_id,
            "recipe": {"name": dag.recipe.name, "version": dag.recipe.version},
            "cache_epoch": hints.cache_epoch if hints is not None else None,
            "started_at": started_at,
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "elapsed_seconds": round(result.elapsed_seconds, 3),
            "status": status,
            "mode": result.mode,
            "targets": list(result.targets),
            "force_steps": sorted(force_steps),
            "write_tier": write_tier if store is not None else None,
            "tiers": store.tier_roots() if store is not None else {},
            "steps": {
                step_id: record.to_dict()
                for step_id, record in result.step_dispositions.items()
            },
            "earlier_rule": {
                step_id: record.earlier_rule
                for step_id, record in result.step_dispositions.items()
                if record.earlier_rule
            },
            "migrated": dict(result.migrated),
            "environment_mismatches": result.environment_mismatches,
        }
        if error is not None:
            manifest["error"] = {
                "type": type(error).__name__,
                "message": _error_text(error),
                "step": getattr(error, "step_id", None),
            }
        try:
            outputs_loc.mkdir()
            manifest_loc = outputs_loc / MANIFEST_FILENAME
            manifest_loc.write_text(json.dumps(manifest, indent=2))
            result.manifest_file = manifest_loc.as_context_value()
        except Exception:  # never mask the run's own error
            result.logs.append("warning: failed to write manifest.json")

    @staticmethod
    def _cleanup_temp_dir(temp_loc: StorageLocation | Path | None) -> None:
        """Remove the run-scoped scratch directory if it exists.

        Windows can briefly hold open NetCDF-backed temp files after the last
        step returns, so a transient lock is retried a few times before the
        error is surfaced. Any other ``OSError`` is raised on the first attempt:
        a POSIX ``EACCES`` is not transient, and retrying only repeats the
        failed removal. Remote scratch has no such locking and is removed in one
        ``fs.rm`` call.

        The caller is responsible for keeping a failure here from deciding the
        run's outcome; see the ``finally`` block in :meth:`execute`.
        """
        if temp_loc is None:
            return
        if isinstance(temp_loc, StorageLocation) and not temp_loc.is_local:
            temp_loc.rm(recursive=True)
            return

        temp_dir = Path(os.fspath(temp_loc))
        if not temp_dir.exists():
            return

        last_error: OSError | None = None
        for attempt in range(_TEMP_DIR_CLEANUP_RETRIES):
            try:
                rmtree(temp_dir)
                return
            except FileNotFoundError:
                return
            except OSError as exc:
                if not temp_dir.exists():
                    return
                if not _is_transient_windows_lock(exc):
                    raise
                last_error = exc
                if attempt == _TEMP_DIR_CLEANUP_RETRIES - 1:
                    break
                gc.collect()
                time.sleep(_TEMP_DIR_CLEANUP_BASE_DELAY * (attempt + 1))

        raise last_error  # type: ignore[misc]

