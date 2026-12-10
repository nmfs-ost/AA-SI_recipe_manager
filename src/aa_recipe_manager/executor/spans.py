"""Index of the time span of each saved mapped instance.

A mapped step saves one checkpoint per instance, typically one per raw file.
Recording the first and last value of each instance's time coordinate lets a
later run see that a time window misses a file without opening its store
(see ``Implementation.span_precheck``).

A missing or unreadable entry only means the store is opened as it would have
been without one. An entry that describes an earlier checkpoint would hide
pings, so the runner keeps the two together: every save records its span, or
clears the one recorded before; a forced run removes the entries of the
instances it replaces before it runs them; and a span is used only for a
checkpoint held in the tier whose index recorded it.

One file per step hash sits beside the step folders of a cache tier, at
``<root>/_span_index/<step>/<hash[:8]>.json``, keyed by full instance hash.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from aa_recipe_manager.executor.checkpoint import _SPAN_INDEX_DIR, entry_dir_parts
from aa_recipe_manager.storage import StorageLocation

#: Folder of the index under a cache tier root.
SPAN_INDEX_DIR = _SPAN_INDEX_DIR

_SCHEMA = 1


def dataset_coord_spans(outputs: Mapping[str, Any] | None) -> dict | None:
    """First and last value of each time dimension of a step's Dataset outputs.

    Only one dimensional, non empty, increasing datetime index coordinates
    count. They are held in memory by xarray even when the data is lazy, so
    this reads nothing from storage. Outputs that hold no xarray object are
    answered without importing xarray.

    Args:
        outputs: A step's output dict.

    Returns:
        ``{output: {dim: [first, last]}}`` as ISO strings, or None when no
        output has such a coordinate.
    """
    candidates = {
        name: value
        for name, value in (outputs or {}).items()
        if _from_xarray(value)
    }
    if not candidates:
        return None

    import pandas as pd
    import xarray as xr

    spans: dict[str, dict[str, list[str]]] = {}
    for name, value in candidates.items():
        if not isinstance(value, xr.Dataset):
            continue
        found: dict[str, list[str]] = {}
        for dim in value.dims:
            index = value.indexes.get(dim)
            if not isinstance(index, pd.DatetimeIndex) or len(index) == 0:
                continue
            if index.tz is not None or not index.is_monotonic_increasing:
                continue
            found[str(dim)] = [index[0].isoformat(), index[-1].isoformat()]
        if found:
            spans[name] = found
    return spans or None


def _from_xarray(value: Any) -> bool:
    """Whether ``value`` is an instance of a class xarray defines."""
    return any(
        cls.__module__.split(".")[0] == "xarray" for cls in type(value).__mro__
    )


def span_index_location(
    root: StorageLocation, step_id: str, step_hash: str
) -> StorageLocation:
    """Where the index file of one step hash lives under a cache tier root."""
    step_dir, key = entry_dir_parts(step_id, step_hash)
    return root / SPAN_INDEX_DIR / step_dir / f"{key}.json"


def read_span_index(
    root: StorageLocation, step_id: str, step_hash: str
) -> dict[str, Any]:
    """Recorded spans of one step hash, keyed by instance hash.

    Returns:
        The entries, or an empty dict when the file is missing, unreadable, or
        belongs to another hash.
    """
    try:
        text = span_index_location(root, step_id, step_hash).read_text()
    except Exception:
        return {}
    return _parse_index(text, step_hash)


def _parse_index(text: str, step_hash: str) -> dict[str, Any]:
    """The entries of an index file's text; empty when it is not one of ours."""
    try:
        data = json.loads(text)
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    if data.get("schema") != _SCHEMA or data.get("step_hash") != step_hash:
        return {}
    spans = data.get("spans")
    return spans if isinstance(spans, dict) else {}


def merge_span_index(
    root: StorageLocation,
    step_id: str,
    step_hash: str,
    entries: Mapping[str, Any],
) -> int:
    """Add or replace entries in the index file of one step hash.

    An entry of None is an instance saved with no span: the span recorded for
    it before is replaced by an empty entry, and an instance that had none
    gets nothing.

    Read, merge and write, so a concurrent writer can lose entries. A later
    run opens those stores and records them again.

    Returns:
        The number of entries that changed; nothing is written when it is 0.
    """
    current = read_span_index(root, step_id, step_hash)
    changed: dict[str, Any] = {}
    for instance_hash, span in entries.items():
        if span is None:
            if current.get(instance_hash):
                changed[instance_hash] = {}
        elif current.get(instance_hash) != span:
            changed[instance_hash] = span
    if not changed:
        return 0
    current.update(changed)
    _write_index(root, step_id, step_hash, current)
    return len(changed)


def drop_span_entries(
    root: StorageLocation,
    step_id: str,
    step_hash: str,
    instance_hashes: set[str],
) -> int:
    """Remove the entries of some instances from the index file of one step hash.

    Done before those instances' checkpoints are replaced, so the entries of
    the step's other instances are kept. The file is deleted when no entry is
    left.

    Returns:
        The number of entries removed; nothing is written when it is 0.

    Raises:
        Exception: When the file exists but cannot be read or written, since
            the entries could then not be removed.
    """
    location = span_index_location(root, step_id, step_hash)
    try:
        text = location.read_text()
    except FileNotFoundError:
        return 0
    current = _parse_index(text, step_hash)
    kept = {key: span for key, span in current.items() if key not in instance_hashes}
    removed = len(current) - len(kept)
    if not removed:
        return 0
    if kept:
        _write_index(root, step_id, step_hash, kept)
    else:
        location.rm()
    return removed


def _write_index(
    root: StorageLocation, step_id: str, step_hash: str, spans: Mapping[str, Any]
) -> None:
    """Write the index file of one step hash, replacing it whole."""
    payload = json.dumps(
        {
            "schema": _SCHEMA,
            "step_id": step_id,
            "step_hash": step_hash,
            "spans": dict(spans),
        },
        indent=1,
        sort_keys=True,
    )
    write_index_file(span_index_location(root, step_id, step_hash), payload)


def write_index_file(target: StorageLocation, payload: str) -> None:
    """Write an index file whole: through a rename locally, one object remotely."""
    target.parent.mkdir()
    if target.is_local:
        path = Path(target.url)
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex[:8]}.tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, path)
    else:
        target.write_text(payload)


def drop_span_index(root: StorageLocation, step_id: str, step_hash: str) -> None:
    """Delete the index file of one step hash, when there is one."""
    span_index_location(root, step_id, step_hash).rm()
