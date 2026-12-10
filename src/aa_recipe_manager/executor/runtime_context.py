# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""Execution context helpers for runtime-specific behavior."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from aa_recipe_manager.storage import StorageLocation


@dataclass(frozen=True)
class ChainInstance:
    """The instance of a mapped or swept chain that a step is running for.

    Attributes:
        chain: The chain's name in run events, its first member.
        index: The instance's position in the fan out, from 0.
        label: A short name for it, such as the file name, or None.
    """

    chain: str
    index: int
    label: str | None = None


@dataclass(frozen=True)
class ExecutionContext:
    mode: str | None = None
    user_cache_dir: Path | StorageLocation | None = None
    step_id: str | None = None
    artifacts_dir: Path | StorageLocation | None = None
    temp_dir: Path | StorageLocation | None = None
    #: Global fsspec storage options for remote (gs://, ...) *input* paths.
    #: Must stay a plain picklable dict so future distributed executors can
    #: re-establish the context inside worker tasks.
    storage_options: Mapping[str, Any] | None = None
    #: Mutable per-step collector for user-facing artifact paths. Ops that write
    #: files (e.g. plotting via ``render_figure``) append each path *relative to
    #: ``artifacts_dir``* here; the executor reads it after the step to record
    #: what was written (see the checkpoint sidecar's ``artifacts`` field). The
    #: field is frozen but the list object is mutated in place. ``None`` when the
    #: executor is not collecting (e.g. generated notebooks).
    artifact_sink: list[str] | None = None
    #: The chain instance being run, None outside a mapped or swept chain.
    instance: ChainInstance | None = None


_EXECUTION_CONTEXT: ContextVar[ExecutionContext] = ContextVar(
    "aa_recipe_manager_execution_context",
    default=ExecutionContext(),
)


def get_execution_context() -> ExecutionContext:
    """Return the current execution context."""
    return _EXECUTION_CONTEXT.get()


@contextmanager
def execution_context(
    *,
    mode: str | None = None,
    user_cache_dir: str | Path | StorageLocation | None = None,
    step_id: str | None = None,
    artifacts_dir: str | Path | StorageLocation | None = None,
    temp_dir: str | Path | StorageLocation | None = None,
    storage_options: Mapping[str, Any] | None = None,
    artifact_sink: list[str] | None = None,
    instance: ChainInstance | None = None,
) -> Iterator[ExecutionContext]:
    """Temporarily set the recipe execution context for the current task.

    Directory values are normalized through :class:`StorageLocation`: local
    paths become plain ``Path`` objects (so consumers using ``pathlib`` are
    unaffected), while fsspec URLs (``gs://`` etc.) are preserved as
    ``StorageLocation`` objects rather than being mangled by ``Path()``.
    """

    def _resolve(value: str | Path | StorageLocation | None):
        if value is None:
            return None
        return StorageLocation.parse(value).as_context_value()

    resolved_user_cache_dir = _resolve(user_cache_dir)
    resolved_artifacts_dir = _resolve(artifacts_dir)
    resolved_temp_dir = _resolve(temp_dir)
    token: Token[ExecutionContext] = _EXECUTION_CONTEXT.set(
        ExecutionContext(
            mode=mode,
            user_cache_dir=resolved_user_cache_dir,
            step_id=step_id,
            artifacts_dir=resolved_artifacts_dir,
            temp_dir=resolved_temp_dir,
            # Empty dicts confuse xarray/zarr ("provided but unused"); publish
            # None instead so consumers can pass the value straight through.
            storage_options=dict(storage_options) if storage_options else None,
            artifact_sink=artifact_sink,
            instance=instance,
        )
    )
    try:
        yield _EXECUTION_CONTEXT.get()
    finally:
        _EXECUTION_CONTEXT.reset(token)
