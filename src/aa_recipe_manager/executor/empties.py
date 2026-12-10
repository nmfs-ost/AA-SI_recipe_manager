# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""Index of the mapped instances of a step that hold nothing.

A mapped step saves one checkpoint per instance, typically one per raw file.
A time window over a survey leaves most instances empty, with every output
None, and an entry per empty instance costs two files for one bit. Their
instance hashes are listed here instead, in one file per step hash.

An instance is held by an entry or by the index, never both. The run records
an instance here only when no entry is listed at its address, removes it when
one is saved there, and drops the instances a forced run replaces before it
runs them. A lost index entry only means the instance is not known to be
empty: it runs again and is recorded again.

One file per step hash sits beside the step folders of a cache tier, at
``<root>/_empty_index/<step>/<hash[:8]>.json``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any

from aa_recipe_manager.executor.checkpoint import _EMPTY_INDEX_DIR, entry_dir_parts
from aa_recipe_manager.executor.spans import write_index_file
from aa_recipe_manager.storage import StorageLocation

#: Folder of the index under a cache tier root.
EMPTY_INDEX_DIR = _EMPTY_INDEX_DIR

_SCHEMA = 1


def empty_index_location(
    root: StorageLocation, step_id: str, step_hash: str
) -> StorageLocation:
    """Where the index file of one step hash lives under a cache tier root."""
    step_dir, key = entry_dir_parts(step_id, step_hash)
    return root / EMPTY_INDEX_DIR / step_dir / f"{key}.json"


def read_empty_index(root: StorageLocation, step_id: str, step_hash: str) -> set[str]:
    """Instance hashes of one step hash recorded as empty.

    Returns:
        The hashes, or an empty set when the file is missing, unreadable, or
        belongs to another hash.
    """
    try:
        text = empty_index_location(root, step_id, step_hash).read_text()
    except Exception:
        return set()
    return set(_parse_index(text, step_hash).get("instances", ()))


def _parse_index(text: str, step_hash: str) -> dict[str, Any]:
    """The ``outputs`` and ``instances`` of an index file's text.

    Empty when the text is not an index file of this step hash.
    """
    try:
        data = json.loads(text)
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    if data.get("schema") != _SCHEMA or data.get("step_hash") != step_hash:
        return {}
    instances = data.get("instances")
    outputs = data.get("outputs")
    return {
        "instances": [h for h in instances if isinstance(h, str)]
        if isinstance(instances, list)
        else [],
        "outputs": list(outputs) if isinstance(outputs, list) else [],
    }


def merge_empty_index(
    root: StorageLocation,
    step_id: str,
    step_hash: str,
    entries: Mapping[str, bool],
    outputs: Iterable[str] = (),
) -> int:
    """Add and remove instances in the index file of one step hash.

    Read, merge and write, so a concurrent writer can lose entries. A later
    run then runs those instances and records them again.

    Args:
        root: The cache tier root.
        step_id: The step.
        step_hash: The step's base hash.
        entries: Instance hashes: True records one as empty, False removes
            one, as when an entry was saved at its address.
        outputs: The step's output port names, kept in the file for readers.

    Returns:
        The number of instances added or removed; nothing is written when it
        is 0. The file is deleted when no instance is left.

    Raises:
        Exception: When the file exists but cannot be read or written. It is
            left as it is, so a passing read error loses nothing.
    """
    location = empty_index_location(root, step_id, step_hash)
    try:
        current = _parse_index(location.read_text(), step_hash)
    except FileNotFoundError:
        current = {}
    held = set(current.get("instances", ()))
    added = {h for h, empty in entries.items() if empty} - held
    removed = {h for h, empty in entries.items() if not empty} & held
    if not added and not removed:
        return 0
    held = (held | added) - removed
    if held:
        ports = sorted(outputs) or current.get("outputs", [])
        _write_index(location, step_id, step_hash, held, ports)
    else:
        location.rm()
    return len(added) + len(removed)


def drop_empty_entries(
    root: StorageLocation,
    step_id: str,
    step_hash: str,
    instance_hashes: set[str],
) -> int:
    """Remove some instances from the index file of one step hash.

    Done before those instances are run again by force, so the index never
    says empty of an instance whose new result is not known yet.

    Returns:
        The number of instances removed; nothing is written when it is 0.

    Raises:
        Exception: When the file exists but cannot be read or written, since
            the instances could then not be removed.
    """
    location = empty_index_location(root, step_id, step_hash)
    try:
        text = location.read_text()
    except FileNotFoundError:
        return 0
    current = _parse_index(text, step_hash)
    held = set(current.get("instances", ()))
    kept = held - instance_hashes
    if len(kept) == len(held):
        return 0
    if kept:
        _write_index(location, step_id, step_hash, kept, current.get("outputs", []))
    else:
        location.rm()
    return len(held) - len(kept)


def drop_empty_index(root: StorageLocation, step_id: str, step_hash: str) -> None:
    """Delete the index file of one step hash, when there is one."""
    empty_index_location(root, step_id, step_hash).rm()


def _write_index(
    location: StorageLocation,
    step_id: str,
    step_hash: str,
    instances: set[str],
    outputs: list[str],
) -> None:
    """Write the index file of one step hash, replacing it whole."""
    payload = json.dumps(
        {
            "schema": _SCHEMA,
            "step_id": step_id,
            "step_hash": step_hash,
            "outputs": list(outputs),
            "instances": sorted(instances),
        },
        separators=(",", ":"),
    )
    write_index_file(location, payload)
