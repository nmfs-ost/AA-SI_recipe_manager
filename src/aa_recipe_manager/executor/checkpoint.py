# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""CheckpointManager: step-output checkpointing and resume support.

Each call to :meth:`save` writes one cached file per output and a per-step
metadata sidecar that records the step hash, output filenames, and how
each output was serialized. :meth:`load` reads them back. Step-hash
mismatch invalidates a cached step entirely.
"""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import pickle
import re
import shutil
import stat
import time
import uuid
import warnings
from collections.abc import Collection, Iterable, Mapping, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from aa_recipe_manager.executor.runtime_context import get_execution_context
from aa_recipe_manager.resolver.params import effective_inputs
from aa_recipe_manager.storage import StorageLocation, is_remote_url

if TYPE_CHECKING:
    from aa_recipe_manager.executor.tiered import CheckpointStore
    from aa_recipe_manager.model.types import (
        CheckpointFormat,
        CheckpointMode,
        DAGNode,
        PipelineDAG,
    )

# Matches ${inputs.name} anywhere within a string (mirrors resolver.params).
_INPUT_REF = re.compile(r"\$\{inputs\.(\w+)\}")


META_SUFFIX = "__cache_meta.json"  # legacy v1 sidecar suffix (step_id-addressed)
META_FILENAME = "meta.json"  # v2 sidecar name inside each <hash> entry dir
CACHE_META_SCHEMA_VERSION = 2
DEFAULT_OUTPUT_ROOT = "recipe_cache"
ZARR_DATA_DIR = "zarr"  # per-format artifact subdir under <run_id>/
JSON_DATA_DIR = "json"
CACHE_METADATA_DIR = "cache_metadata"  # legacy v1 sidecar directory
IMAGE_DATA_DIR = "images"
OTHER_DATA_DIR = "other"
PROVENANCE_DIR = "provenance"

#: Legacy (v1, step_id-addressed) cache directories swept by ``clean --all``.
#: These are literal historical names (the current active subdir names are
#: shorter — ``zarr``/``json`` — and live nested under each entry, not at the
#: cache root, so they are not confused with these root-level v1 leftovers).
_LEGACY_CACHE_DIRS = (
    "cache_metadata",
    "zarr_data",
    "json_data",
    "images",
    "other",
)

#: Root folder of the instance time span index (see ``executor/spans.py``).
_SPAN_INDEX_DIR = "_span_index"

#: Root folder of the empty instance index (see ``executor/empties.py``).
_EMPTY_INDEX_DIR = "_empty_index"

#: Note left at an entry's address naming the hash an alias records it at
#: (see :meth:`CheckpointManager.write_alias`).
ALIASED_FILENAME = "aliased.json"


#: Number of leading hex chars of the step hash used for the on-disk/GCS
#: entry directory name (``<step_id>/<hash[:N]>``). The *full* step hash
#: remains the authoritative identity (stored in the sidecar and checked on
#: every read); this component only disambiguates different computations of
#: the *same* step, and is kept short so the human-readable step id can sit in
#: the path while deeply-nested Zarr stores stay under Windows' 260-char
#: MAX_PATH limit. 8 hex = 32 bits: a prefix collision among versions of one
#: step is very unlikely, and even then the full-hash check turns it into a
#: cache miss (recompute), never a false hit — so this can be short without
#: compromising correctness, buying back path length for deeply-nested Zarr
#: stores with long internal variable names.
_ENTRY_HASH_LEN = 8

#: Characters allowed verbatim in the human-readable step-id path component;
#: anything else is replaced with ``_`` so recipe step ids stay filesystem- and
#: object-store-safe.
_SAFE_COMPONENT = re.compile(r"[^A-Za-z0-9._-]")


def _sanitize_component(name: str) -> str:
    """Filesystem/object-store-safe form of a step id for a directory name."""
    return _SAFE_COMPONENT.sub("_", name) or "_"


def entry_dir_parts(step_id: str, step_hash: str) -> tuple[str, str]:
    """Relative directory parts for a cached step: ``(step_dir, hash_key)``.

    The entry lives at ``<step_id>/<hash[:16]>`` so the cache is browsable by
    step name at the top level while a short hash component disambiguates
    different computations of the same step (e.g. different params). Both parts
    are deterministic from ``(step_id, step_hash)`` — data the reader already
    has when it looks a step up — so a curated survey entry and a user run
    resolve to the same directory in every environment. The **full** step hash
    remains the authoritative identity in the sidecar (see
    :data:`_ENTRY_HASH_LEN`).

    Trade-off: because the step id is in the path, two *differently named*
    steps with an identical computation no longer share one entry. In practice
    this is nearly vacuous — forks keep upstream step ids, so shared subgraphs
    still dedupe — and it buys direct filesystem browsability.
    """
    return _sanitize_component(step_id), step_hash[:_ENTRY_HASH_LEN]


def generate_run_id() -> str:
    """Short, collision-safe run identifier for the per-run artifact subdir.

    Used as the artifact subdirectory inside each content-addressed cache
    entry, so concurrent writers of the same step hash never share object
    keys (the commit protocol's no-interleaving invariant). Kept compact to
    conserve path length on Windows; the full run timestamp lives in the
    sidecar's ``created_at`` and the manifest's ``started_at`` fields. The
    six-hex random suffix (24 bits) distinguishes writers racing on the same
    entry within the same second.
    """
    stamp = datetime.now(timezone.utc).strftime("%H%M%S")
    return f"{stamp}-{uuid.uuid4().hex[:6]}"


CleanMode = Literal["intermediate", "all", "stale"]

_DEFAULT_CHECKPOINT_MODE: CheckpointMode = "explicit"


def _referenced_pipeline_inputs(node: DAGNode) -> set[str]:
    """Names of pipeline inputs (``${inputs.x}``) referenced by a step.

    Scans the step's input wiring, raw params, and resolved params so that a
    change to a referenced pipeline-input *value* participates in the step's
    cache hash without dragging in unrelated inputs.
    """
    names: set[str] = set()
    for values in (node.step.inputs, node.step.params, node.resolved_params):
        _scan_input_refs(list(values.values()), names)
    return names


def _scan_input_refs(value: Any, names: set[str]) -> None:
    """Add the ``${inputs.x}`` names found anywhere in ``value`` to ``names``."""
    if isinstance(value, str):
        names.update(_INPUT_REF.findall(value))
    elif isinstance(value, (list, tuple)):
        for item in value:
            _scan_input_refs(item, names)
    elif isinstance(value, dict):
        for item in value.values():
            _scan_input_refs(item, names)


def _recorded_inputs(
    node: DAGNode, effective: dict[str, Any], fingerprinted: Collection[str]
) -> dict[str, Any]:
    """The pipeline input values a step's fingerprint records.

    Args:
        node: The step's DAG node.
        effective: The value in use for each input the step references.
        fingerprinted: The inputs read through a fingerprinted declaration.

    Returns:
        The value for an input the step's wiring references, one a resolved
        param still names (a DAG built without the run's inputs), or a
        fingerprinted one that is set; ``None`` for the rest, whose values
        the resolved params hold.
    """
    by_value: set[str] = set()
    _scan_input_refs(list(node.step.inputs.values()), by_value)
    _scan_input_refs(list(node.resolved_params.values()), by_value)
    return {
        name: value
        if name in by_value or (name in fingerprinted and value is not None)
        else None
        for name, value in effective.items()
    }


def _reads_unpassed_default(
    node: DAGNode,
    pipeline_inputs: Mapping[str, Any],
    input_declarations: Mapping[str, Any],
) -> bool:
    """Whether a step's wiring takes a default the earlier hash rule missed.

    True when the step's wiring reads a declared default the run did not
    pass. Under the earlier rule such wiring got no value, so no entry saved
    then holds what the step computes now. Only wiring is checked: the value
    of a default a param reads was in the earlier hash too, through the
    resolved param, so its earlier entry is still used. The contents of a
    fingerprinted folder left at its default are a separate question (see
    :func:`_default_folder_unseen`).
    """
    wiring: set[str] = set()
    _scan_input_refs(list(node.step.inputs.values()), wiring)
    return any(
        name not in pipeline_inputs
        and getattr(input_declarations.get(name), "default", None) is not None
        for name in wiring
    )


def _default_folder_unseen(
    node: DAGNode,
    fingerprint: Mapping[str, Any],
    pipeline_inputs: Mapping[str, Any],
    input_declarations: Mapping[str, Any],
) -> bool:
    """Whether a step reads a default folder the earlier hash rule never listed.

    Under the earlier rule a fingerprinted input the run did not pass had no
    value, so the folder its default names was not listed, and an entry saved
    then may hold the result of other contents than the current hash records.
    True when the step references such an input, unless one of its own
    fingerprinted params holds the same path with the same listing, which
    put the contents in the earlier hash as well.

    Args:
        node: The step's DAG node.
        fingerprint: The step's fingerprint under the current rule.
        pipeline_inputs: The input values the run passed.
        input_declarations: The recipe's input declarations.
    """
    seen = [
        (str(node.resolved_params.get(name)), listing)
        for name, listing in fingerprint["param_paths"].items()
    ]
    for name, listing in fingerprint["pipeline_input_paths"].items():
        default = getattr(input_declarations.get(name), "default", None)
        if name in pipeline_inputs or default is None:
            continue
        if (str(default), listing) not in seen:
            return True
    return False


def _info_checksum(info: dict[str, Any]) -> list[str] | None:
    """Best-effort content checksum from an fsspec info/listing dict.

    Prefers strong content hashes: gcsfs exposes ``md5Hash`` and ``crc32c``
    in the same HEAD/LIST response; S3/HTTP backends expose ``ETag``. Returns
    ``[algorithm, value]`` or ``None`` when the backend reports no checksum.
    """
    for key, alg in (
        ("md5Hash", "md5"),
        ("crc32c", "crc32c"),
        ("ETag", "etag"),
        ("etag", "etag"),
    ):
        value = info.get(key)
        if value:
            return [alg, str(value)]
    return None


def _remote_entry_signal(
    entry: dict[str, Any], kind: str, effective_mode: str
) -> dict[str, Any]:
    """Per-entry data signal for a remote listing, by resolved fingerprint mode.

    ``names`` adds nothing; ``size`` adds the byte size; ``checksum`` adds the
    object store's content hash (md5/crc32c/etag) when present, falling back to
    size for entries the backend reports no checksum for (subdirs, composite
    objects). ``mtime`` is never included — on object stores it is upload time.
    """
    signal: dict[str, Any] = {}
    if effective_mode == "size":
        signal["size"] = entry.get("size")
    elif effective_mode == "checksum":
        checksum = _info_checksum(entry) if kind == "file" else None
        if checksum is not None:
            signal["checksum"] = checksum
        else:
            signal["size"] = entry.get("size")
    return signal


def _remote_path_fingerprint(
    path_value: str,
    storage_options: dict[str, Any] | None = None,
    *,
    mode: str = "auto",
) -> dict[str, Any]:
    """Location-independent fingerprint for an fsspec URL (gs://, s3://, ...).

    Uses ``fs.info`` for objects and a sorted top-level ``fs.ls`` for prefixes.
    The returned dict carries **no path and no mtime** — only per-entry
    basenames plus the data signal selected by ``mode`` (see
    :data:`~aa_recipe_manager.model.types.FingerprintMode`); ``auto`` resolves to
    ``checksum`` remotely, which rides the single LIST response for free on GCS.
    Costs one HEAD/LIST per fingerprinted input per run.

    Credential or network failures degrade to a ``remote-unverified``
    fingerprint carrying a unique nonce: the input is treated as *changed*
    (guaranteed cache miss) rather than crashing the hash computation. A
    false miss recomputes; a false hit would silently reuse results built
    from unverified remote state.

    ``storage_options`` is transport-only: it authenticates the stat calls but
    never enters the returned fingerprint (credentials must not change cache
    keys).
    """
    effective_mode = "checksum" if mode == "auto" else mode
    try:
        fs, fs_path = __import__("fsspec.core", fromlist=["url_to_fs"]).url_to_fs(
            path_value, **(storage_options or {})
        )
        if not fs.exists(fs_path):
            return {"kind": "missing"}
        info = fs.info(fs_path)
        if info.get("type") == "directory":
            entries: list[dict[str, Any]] = []
            for entry in sorted(fs.ls(fs_path, detail=True), key=lambda e: e["name"]):
                kind = "dir" if entry.get("type") == "directory" else "file"
                entry_fp: dict[str, Any] = {
                    "name": entry["name"].rstrip("/").rsplit("/", 1)[-1],
                    "kind": kind,
                }
                entry_fp.update(_remote_entry_signal(entry, kind, effective_mode))
                entries.append(entry_fp)
            return {"kind": "dir", "entries": entries}
        fingerprint: dict[str, Any] = {
            "kind": "file",
            "name": fs_path.rstrip("/").rsplit("/", 1)[-1],
        }
        fingerprint.update(_remote_entry_signal(info, "file", effective_mode))
        return fingerprint
    except Exception as exc:  # missing creds, transient network, driver absent
        warnings.warn(
            f"could not fingerprint remote path {path_value!r} ({exc}); "
            "treating as changed for cache keying — this run will not reuse "
            "cached results that depend on it",
            RuntimeWarning,
            stacklevel=2,
        )
        return {
            "kind": "remote-unverified",
            "nonce": uuid.uuid4().hex,
        }


def _local_checksum(path: Path) -> list[str]:
    """Streaming sha256 of a local file, returned as ``["sha256", hexdigest]``.

    Matches the ``[algorithm, value]`` shape of remote checksums. Reads the whole
    file, so ``checksum`` mode is opt-in and costly for large local inputs.
    """
    hasher = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return ["sha256", hasher.hexdigest()]


def _local_entry_signal(
    path: Path, is_file: bool, effective_mode: str
) -> dict[str, Any]:
    """Per-entry data signal for a local path, by resolved fingerprint mode.

    ``names`` adds nothing; ``size`` adds the byte size (``None`` for dirs);
    ``checksum`` adds a content hash of files (``None`` for dirs). ``mtime`` is
    never included — re-copying identical bytes changes it and would false-miss.
    """
    signal: dict[str, Any] = {}
    if effective_mode == "size":
        signal["size"] = path.stat().st_size if is_file else None
    elif effective_mode == "checksum":
        signal["checksum"] = _local_checksum(path) if is_file else None
    return signal


def _path_fingerprint(
    path_value: Any,
    storage_options: dict[str, Any] | None = None,
    *,
    mode: str = "auto",
    base_dir: str | Path | None = None,
) -> dict[str, Any] | None:
    """Return a location-independent fingerprint for a path-like value.

    Directories fingerprint to a sorted top-level listing of basenames plus the
    per-entry data signal selected by ``mode`` (see
    :data:`~aa_recipe_manager.model.types.FingerprintMode`); ``auto`` resolves to
    ``size`` locally. The result carries **no path and no mtime**, so the same
    files under a moved/renamed folder fingerprint identically.

    fsspec URLs are fingerprinted remotely via :func:`_remote_path_fingerprint`;
    ``storage_options`` authenticates those calls but never enters the result.
    A relative local path is read under ``base_dir`` (default: the working
    directory); the result does not depend on which.
    """
    if path_value is None:
        return None
    if not isinstance(path_value, (str, Path)):
        path_value = str(path_value)
    if is_remote_url(path_value):
        return _remote_path_fingerprint(str(path_value), storage_options, mode=mode)
    effective_mode = "size" if mode == "auto" else mode
    path = Path(path_value)
    if base_dir is not None and not path.is_absolute():
        path = Path(base_dir) / path
    if not path.exists():
        return {"kind": "missing"}
    if path.is_file():
        fingerprint: dict[str, Any] = {"kind": "file", "name": path.name}
        fingerprint.update(_local_entry_signal(path, True, effective_mode))
        return fingerprint
    if path.is_dir():
        entries: list[dict[str, Any]] = []
        for entry in sorted(path.iterdir(), key=lambda item: item.name):
            is_file = entry.is_file()
            entry_fp: dict[str, Any] = {
                "name": entry.name,
                "kind": "file" if is_file else "dir",
            }
            entry_fp.update(_local_entry_signal(entry, is_file, effective_mode))
            entries.append(entry_fp)
        return {"kind": "dir", "entries": entries}
    return {"kind": "other", "name": path.name}


#: Placeholder that replaces a fingerprinted path's literal value in the emitted
#: step fingerprint, so a folder's *location* never contributes to the hash (its
#: content identity travels via ``pipeline_input_paths`` / ``param_paths``).
_FINGERPRINTED_PATH_SENTINEL = "<fingerprinted-path>"


def _scrub_paths(
    mapping: dict[str, Any] | None, paths: set[str]
) -> dict[str, Any] | None:
    """Return ``mapping`` with any top-level value equal to a fingerprinted path
    replaced by the sentinel. A no-op when nothing is fingerprinted."""
    if not paths or not mapping:
        return mapping
    return {
        key: (
            _FINGERPRINTED_PATH_SENTINEL
            if isinstance(value, (str, Path)) and str(value) in paths
            else value
        )
        for key, value in mapping.items()
    }


def _cached_path_fingerprint(
    value: Any,
    storage_options: dict[str, Any] | None,
    mode: str,
    cache: MutableMapping[tuple[str, str], Any] | None,
    base_dir: str | Path | None = None,
    memo: MutableMapping[tuple[str, str], Any] | None = None,
) -> dict[str, Any] | None:
    """:func:`_path_fingerprint`, memoized in ``cache`` when one is given.

    The cache is keyed by the path as read, so a relative path under two base
    directories gives two entries. A ``missing`` or ``remote-unverified``
    result is returned but not kept: the path may appear, or a transient
    remote error clear, before the next call. ``memo`` keeps every result,
    those two included, for the length of one hashing pass.
    """
    if cache is None and memo is None:
        return _path_fingerprint(value, storage_options, mode=mode, base_dir=base_dir)
    effective = str(value)
    if (
        base_dir is not None
        and isinstance(value, (str, Path))
        and not is_remote_url(value)
        and not Path(value).is_absolute()
    ):
        effective = str(Path(base_dir) / value)
    key = (effective, mode)
    for kept in (memo, cache):
        if kept is not None and key in kept:
            return kept[key]
    fingerprint = _path_fingerprint(
        value, storage_options, mode=mode, base_dir=base_dir
    )
    if memo is not None:
        memo[key] = fingerprint
    kind = fingerprint.get("kind") if isinstance(fingerprint, dict) else None
    if cache is not None and kind not in ("missing", "remote-unverified"):
        cache[key] = fingerprint
    return fingerprint


def _step_fingerprint(
    node: DAGNode,
    pipeline_inputs: dict[str, Any],
    input_declarations: dict[str, Any],
    storage_options: dict[str, Any] | None = None,
    path_fingerprint_cache: MutableMapping[tuple[str, str], Any] | None = None,
    base_dir: str | Path | None = None,
    *,
    legacy: bool = False,
    memo: MutableMapping[tuple[str, str], Any] | None = None,
) -> dict[str, Any]:
    """Content fingerprint of a single step's definition.

    Captures everything that can change a step's outputs *locally*: its cache
    identity (``cache_key`` + explicit ``version`` levers — deliberately *not*
    the op name / callable path / implementation key, so renames and refactors
    stay cache-neutral), input/param wiring, resolved params, mapping/sweep
    declarations, and the values of any pipeline inputs the step references.
    Upstream data dependencies are folded in separately via the Merkle parent
    hashes in :func:`compute_step_fingerprints`. Relative local paths are read
    under ``base_dir`` (default: the working directory); the hash does not
    depend on which.

    A pipeline input counts by the value the step uses, whether a run passed
    it or the recipe's default supplied it, so the same values give the same
    hash wherever they were set. An input a param references is recorded as
    ``None``, since the resolved param already holds its value; one the
    step's wiring references is recorded by value. ``legacy`` gives the
    earlier rule instead, which recorded only the values a run passed, so
    entries saved under it can still be found. ``memo`` keeps every path
    fingerprint of one hashing pass (see :func:`_cached_path_fingerprint`).
    """
    step = node.step
    impl = node.implementation
    custom = step.custom_spec
    referenced = _referenced_pipeline_inputs(node)
    values = (
        pipeline_inputs
        if legacy
        else effective_inputs(input_declarations, pipeline_inputs)
    )
    resolved_inputs = {name: values.get(name) for name in sorted(referenced)}

    # Fingerprinted path inputs/params fold a location-independent listing into
    # the hash and, so the folder *location* never enters the key, have their
    # literal path scrubbed from every emitted value dict (see _scrub_paths).
    fingerprinted_paths: set[str] = set()
    pipeline_input_paths: dict[str, Any] = {}
    for name in sorted(referenced):
        fp_mode = getattr(input_declarations.get(name), "fingerprint_mode", "off")
        if fp_mode != "off":
            value = resolved_inputs[name]
            pipeline_input_paths[name] = _cached_path_fingerprint(
                value, storage_options, fp_mode, path_fingerprint_cache, base_dir, memo
            )
            if isinstance(value, (str, Path)):
                fingerprinted_paths.add(str(value))
    param_paths: dict[str, Any] = {}
    for name, declaration in sorted(node.spec.params.items()):
        fp_mode = getattr(declaration, "fingerprint_mode", "off")
        if fp_mode != "off":
            value = node.resolved_params.get(name)
            param_paths[name] = _cached_path_fingerprint(
                value, storage_options, fp_mode, path_fingerprint_cache, base_dir, memo
            )
            if isinstance(value, (str, Path)):
                fingerprinted_paths.add(str(value))
    if custom is None:
        custom_dump = None
    elif custom.cache_key is not None:
        # A pinned cache_key makes callable renames / doc edits cache-neutral
        # for custom steps too; everything semantic stays in the dump.
        custom_dump = custom.model_dump(exclude={"callable_path", "description"})
    else:
        custom_dump = custom.model_dump()
    return {
        "cache_key": (
            (custom.cache_key if custom is not None else None)
            or node.spec.cache_key
            or step.op
        ),
        "version": (
            (custom.version if custom is not None else None) or node.spec.version
        ),
        "impl_version": impl.version if impl is not None else None,
        "inputs": _scrub_paths(step.inputs, fingerprinted_paths),
        "params": _scrub_paths(step.params, fingerprinted_paths),
        "resolved_params": _scrub_paths(node.resolved_params, fingerprinted_paths),
        "map_over": step.map_over,
        "collect": step.collect,
        "sweep": step.sweep.model_dump() if step.sweep is not None else None,
        "param_map": impl.param_map if impl is not None else None,
        "output_map": impl.output_map if impl is not None else None,
        "custom_spec": custom_dump,
        "pipeline_inputs": _scrub_paths(
            resolved_inputs
            if legacy
            else _recorded_inputs(node, resolved_inputs, pipeline_input_paths),
            fingerprinted_paths,
        ),
        "pipeline_input_paths": pipeline_input_paths,
        "param_paths": param_paths,
    }


def _step_upstream(dag: PipelineDAG) -> dict[str, set[str]]:
    """Map each step id to the set of step ids that feed it (data + ordering)."""
    upstream: dict[str, set[str]] = {sid: set() for sid in dag.topological_order}
    for edge in dag.edges:
        upstream.setdefault(edge.target_step_id, set()).add(edge.source_step_id)
    for step_id in dag.topological_order:
        node = dag.nodes[step_id]
        for dep in node.step.depends_on or []:
            upstream.setdefault(step_id, set()).add(dep)
    return upstream


@dataclass
class StepFingerprints:
    """Per-step Merkle hashes plus the exact payloads that were hashed.

    ``payloads`` maps each step id to the JSON-round-tripped payload whose
    canonical serialization produced ``hashes[step_id]``. Persisting these in
    checkpoint sidecars is what powers ``explain-cache``: a stored payload can
    be diffed field-by-field against a recomputed one to report exactly why a
    cache entry missed. Round-tripping through JSON means the stored object is
    byte-equivalent to what was hashed (no ``default=str`` type skew).
    """

    hashes: dict[str, str]
    payloads: dict[str, dict[str, Any]]
    #: The hash each step had under the earlier pipeline input rule, for the
    #: steps where it differs. Entries saved before the rule changed sit at
    #: these addresses (see :func:`_step_fingerprint`). A step that reads a
    #: default the earlier rule did not account for (see
    #: :func:`_reads_unpassed_default` and :func:`_default_folder_unseen`),
    #: and every step after it, has none.
    legacy_hashes: dict[str, str] = field(default_factory=dict)


def compute_step_fingerprints(
    dag: PipelineDAG,
    pipeline_inputs: dict[str, Any] | None = None,
    *,
    storage_options: dict[str, Any] | None = None,
    path_fingerprint_cache: MutableMapping[tuple[str, str], Any] | None = None,
    base_dir: str | Path | None = None,
) -> StepFingerprints:
    """Per-step Merkle hashes + hashed payloads for content-addressed caching.

    Each step's hash combines a fingerprint of the step's own definition (see
    :func:`_step_fingerprint`) with the hashes of every upstream step that
    feeds one of its inputs, plus the recipe-level cache epoch
    (``execution.cache_epoch``). Because steps are visited in topological
    order, every parent hash is available before its children are computed.

    The practical effect: editing a step (e.g. changing a param on a late ML
    step) only changes that step's hash and the hashes of its descendants.
    Unaffected upstream checkpoints keep the same hash and are reused on the
    next run, instead of the whole recipe being treated as new. Bumping the
    cache epoch changes *every* hash — the deliberate invalidate-everything
    lever.

    ``path_fingerprint_cache`` memoizes folder and file fingerprints by
    ``(path, mode)`` across calls, so a session can avoid listing the same
    remote folder again. The caller decides how long a cached listing is
    trusted. Relative local paths are read under ``base_dir`` (default: the
    working directory); the hash does not depend on which.
    """
    pipeline_inputs = pipeline_inputs or {}
    input_declarations = dag.recipe.inputs
    hints = dag.recipe.execution
    epoch = hints.cache_epoch if hints is not None else None
    upstream = _step_upstream(dag)
    # Both rules read the same paths; fingerprint each one once.
    memo: dict[tuple[str, str], Any] = {}
    hashes: dict[str, str] = {}
    legacy: dict[str, str] = {}
    payloads: dict[str, dict[str, Any]] = {}

    def payload(fingerprint: dict[str, Any], parent_hashes: list[str]) -> bytes:
        return json.dumps(
            {"fingerprint": fingerprint, "parents": parent_hashes, "epoch": epoch},
            sort_keys=True,
            default=str,
        ).encode("utf-8")

    for step_id in dag.topological_order:
        node = dag.nodes[step_id]
        args = (
            node,
            pipeline_inputs,
            input_declarations,
            storage_options,
            path_fingerprint_cache,
            base_dir,
        )
        fingerprint = _step_fingerprint(*args, memo=memo)
        parents = sorted(p for p in upstream.get(step_id, set()) if p in hashes)
        payload_bytes = payload(fingerprint, [hashes[p] for p in parents])
        hashes[step_id] = hashlib.sha256(payload_bytes).hexdigest()
        payloads[step_id] = json.loads(payload_bytes.decode("utf-8"))
        # A step that uses a default the earlier rule missed, as a value or
        # as a folder's contents, and every step after it, has no earlier
        # entry to fall back on.
        if (
            any(p not in legacy for p in parents)
            or _reads_unpassed_default(node, pipeline_inputs, input_declarations)
            or _default_folder_unseen(
                node, fingerprint, pipeline_inputs, input_declarations
            )
        ):
            continue
        # The rules differ only for a step that references a pipeline input,
        # and for the steps after one.
        earlier = (
            _step_fingerprint(*args, legacy=True, memo=memo)
            if fingerprint["pipeline_inputs"]
            else fingerprint
        )
        legacy[step_id] = hashlib.sha256(
            payload(earlier, [legacy[p] for p in parents])
        ).hexdigest()
    return StepFingerprints(
        hashes=hashes,
        payloads=payloads,
        legacy_hashes={
            step_id: value
            for step_id, value in legacy.items()
            if value != hashes[step_id]
        },
    )


def compute_step_hashes(
    dag: PipelineDAG,
    pipeline_inputs: dict[str, Any] | None = None,
    *,
    storage_options: dict[str, Any] | None = None,
    path_fingerprint_cache: MutableMapping[tuple[str, str], Any] | None = None,
    base_dir: str | Path | None = None,
) -> dict[str, str]:
    """Per-step Merkle hashes used for content-addressed checkpoint caching.

    Thin wrapper over :func:`compute_step_fingerprints` for callers that only
    need the hashes (the fingerprint payloads are discarded). Relative local
    paths are read under ``base_dir`` (default: the working directory); the
    hash does not depend on which.
    """
    return compute_step_fingerprints(
        dag,
        pipeline_inputs,
        storage_options=storage_options,
        path_fingerprint_cache=path_fingerprint_cache,
        base_dir=base_dir,
    ).hashes


@dataclass
class ExecutionPlan:
    """Plan describing which steps run, load, or can be fully pruned.

    ``blockers`` lists intermediate must-run steps that lack a checkpoint,
    limiting how far upstream the resume frontier can reach. Non-empty when
    a partial cache exists but some intermediate step cannot be skipped.
    ``untargeted`` holds the steps outside the ancestry of ``targets`` when a
    run is aimed at particular steps; it is empty for a whole recipe run.
    """

    must_run: set[str]
    loadable: set[str]
    marker_hits: set[str]
    pruned: set[str]
    blockers: list[str]
    untargeted: set[str] = field(default_factory=set)
    targets: tuple[str, ...] = ()
    #: Steps recomputed because they were forced or descend from a forced
    #: step, among those that run.
    forced: set[str] = field(default_factory=set)


def resume_blockers(plan: ExecutionPlan, policy: Iterable[str]) -> list[str]:
    """The plan's blockers that the run's checkpoint policy does not save.

    A blocker the policy saves stops limiting the frontier after this run, so
    only the rest are worth reporting.
    """
    policy = set(policy)
    return [step_id for step_id in plan.blockers if step_id not in policy]


def blockers_note(blockers: Iterable[str]) -> str:
    """One line saying which unsaved steps later runs have to start before."""
    return (
        "these steps are not saved, so later runs start before them: "
        + ", ".join(blockers)
    )


def _step_downstream(dag: PipelineDAG) -> dict[str, set[str]]:
    """Map each step id to the step ids it feeds (data + ordering)."""
    downstream: dict[str, set[str]] = {sid: set() for sid in dag.topological_order}
    for step_id, parents in _step_upstream(dag).items():
        for parent in parents:
            downstream.setdefault(parent, set()).add(step_id)
    return downstream


#: Run-level artifact-regeneration modes (``--regenerate``). ``auto`` honors
#: each step's ``regenerate`` attribute; ``off`` disables all regeneration;
#: ``sinks`` forces every sink step; ``all`` forces every artifact-emitting step.
REGENERATE_MODES = ("auto", "off", "sinks", "all")


def _artifacts_present(
    checkpoints: CheckpointStore | CheckpointManager,
    step_id: str,
    outputs_loc: StorageLocation | None,
    *,
    is_side_effect: bool,
) -> bool:
    """True when a step's recorded artifacts all exist under the outputs dir.

    Interpretation of the recorded list (see ``_StepCacheMeta.artifacts``):

    * ``None`` — the entry predates artifact recording (unverifiable); *absent*
      so ``if-missing`` regenerates once and self-heals.
    * ``[]`` — nothing was captured. A side-effect step (sink / no-output)
      exists to emit an artifact, so an empty record means recording was
      unavailable (e.g. an older plotting lib that didn't report its paths) —
      *absent* so it regenerates. A non-sink data step may legitimately emit
      nothing, so for it an empty record is *present* (don't recompute forever).
    * non-empty — present iff every listed path exists under ``outputs_loc``.

    A missing outputs location is unverifiable and treated as absent.
    """
    recorded = checkpoints.recorded_artifacts(step_id)
    if not recorded:
        # None (pre-feature) or [] (nothing captured). Present only for a
        # non-sink step that recorded an explicit empty list.
        return recorded == [] and not is_side_effect
    if outputs_loc is None:
        return False
    return all((outputs_loc / rel).exists() for rel in recorded)


def _emits_artifacts(
    node: DAGNode,
    checkpoints: CheckpointStore | CheckpointManager,
    step_id: str,
) -> bool:
    """Best-effort test for whether a step produces user-facing artifacts.

    True for sinks/no-output steps, for steps that opt into regeneration with a
    ``regenerate`` attribute, or for steps whose recorded artifact list is
    non-empty. Used by ``--regenerate all`` so plain data steps that emit
    nothing are left cached rather than needlessly recomputed.
    """
    if node.spec.sink or not node.spec.outputs:
        return True
    if node.step.regenerate is not None:
        return True
    return bool(checkpoints.recorded_artifacts(step_id))


def _should_regenerate(
    node: DAGNode,
    step_id: str,
    *,
    mode: str,
    checkpoints: CheckpointStore | CheckpointManager,
    outputs_loc: StorageLocation | None,
) -> bool:
    """Whether a step must re-run this run to (re)produce its artifacts.

    Resolves the run-level ``mode`` against the per-step ``regenerate``
    attribute and current artifact presence. ``off`` disables everything;
    ``all`` forces every artifact-emitting step; ``sinks`` forces sink steps;
    otherwise the per-step attribute decides (``always`` unconditionally,
    ``if-missing`` only when a recorded artifact is absent).
    """
    if mode == "off":
        return False
    is_side_effect = node.spec.sink or not node.spec.outputs
    if mode == "all" and _emits_artifacts(node, checkpoints, step_id):
        return True
    if mode == "sinks" and is_side_effect:
        return True
    attr = node.step.regenerate
    if attr == "always":
        return True
    if attr == "if-missing":
        return not _artifacts_present(
            checkpoints, step_id, outputs_loc, is_side_effect=is_side_effect
        )
    return False


def check_step_ids(dag: PipelineDAG, step_ids: Iterable[str], what: str) -> None:
    """Raise ``UnknownStepError`` naming any id in ``step_ids`` that is not a step.

    Args:
        dag: The pipeline.
        step_ids: Ids a caller named.
        what: What the ids were passed as, for the message.
    """
    from aa_recipe_manager.exceptions import UnknownStepError

    unknown = sorted(set(step_ids) - set(dag.nodes))
    if not unknown:
        return
    parts = []
    suggested = False
    for step_id in unknown:
        close = difflib.get_close_matches(step_id, list(dag.nodes), n=3)
        suggested = suggested or bool(close)
        hint = f" (did you mean {' or '.join(repr(c) for c in close)}?)"
        parts.append(f"{step_id!r}" + (hint if close else ""))
    message = f"unknown step id(s) passed to {what}: {', '.join(parts)}"
    if not suggested:
        message += f"; valid ids: {sorted(dag.nodes)}"
    raise UnknownStepError(message)


def target_ancestry(dag: PipelineDAG, targets: Iterable[str]) -> set[str]:
    """The targets plus every step they depend on, by data edge or ``depends_on``."""
    upstream = _step_upstream(dag)
    ancestry: set[str] = set()
    stack = list(targets)
    while stack:
        step_id = stack.pop()
        if step_id in ancestry:
            continue
        ancestry.add(step_id)
        stack.extend(upstream.get(step_id, ()))
    return ancestry


def check_run_only(
    dag: PipelineDAG,
    targets: Collection[str],
    must_run: Collection[str],
    upstream: dict[str, set[str]] | None = None,
    *,
    fanned_out_missing: Iterable[str] = (),
) -> None:
    """Raise when a run only would compute a step besides its targets.

    Mapped and swept steps in ``must_run`` are left out: their cache state is
    per instance, so the caller passes the ones that would compute as
    ``fanned_out_missing`` (the plan preview does), or the worker checks them
    instance by instance. Direct parents of the targets are named when any of
    them is missing, since those are what the user has to run first.

    Raises:
        UpstreamNotCachedError: A step other than a target would compute.
    """
    from aa_recipe_manager.exceptions import UpstreamNotCachedError

    targets = tuple(targets)
    if upstream is None:
        upstream = _step_upstream(dag)
    offenders = {
        step_id
        for step_id in must_run
        if step_id not in targets
        and not (dag.nodes[step_id].is_mapped or dag.nodes[step_id].is_swept)
    }
    offenders.update(s for s in fanned_out_missing if s not in targets)
    parents = {p for t in targets for p in upstream.get(t, ())}
    if offenders & parents:
        raise UpstreamNotCachedError(targets, offenders & parents)
    if offenders:
        raise UpstreamNotCachedError(targets, offenders, parents=False)


def plan_execution(
    dag: PipelineDAG,
    checkpoints: CheckpointStore | CheckpointManager | None,
    *,
    force: bool = False,
    regenerate: str = "auto",
    outputs_loc: StorageLocation | None = None,
    targets: Collection[str] | None = None,
    force_steps: Collection[str] = (),
    only: bool = False,
) -> ExecutionPlan:
    """Plan minimal correct execution for a DAG given current checkpoints.

    The planner walks the DAG backward from the required goal steps (terminal
    steps, sinks, no-output steps, recipe-declared outputs, and any step that
    must regenerate its artifacts this run). When a required step has a valid
    checkpoint, that checkpoint becomes the frontier and its ancestors are not
    pulled in. When a required side-effect step has a valid marker, the step is
    skipped and its ancestors are likewise pruned. A step selected for
    regeneration (see :func:`_should_regenerate`) re-runs instead of loading /
    marker-skipping, pulling its parents onto the frontier so its inputs load
    from cache.

    Args:
        dag: The pipeline to plan.
        checkpoints: The checkpoint store, or ``None`` when checkpoints are off.
        force: Re-run every needed step.
        regenerate: Artifact regeneration mode, one of ``REGENERATE_MODES``.
        outputs_loc: The outputs directory, for ``if-missing`` artifact checks.
        targets: Steps to run to. The goals become these steps alone, and every
            step outside their ancestry is untargeted: it is not run, loaded
            or pruned. A cached target loads.
        force_steps: Steps that recompute even when cached. They are goals of
            the run and their parents join the frontier. Their descendants
            that the run's goals need recompute as well, since a cached
            descendant was computed from the old value. A forced step outside
            the targets' ancestry stays untargeted.
        only: Run the targets alone. Raises
            :class:`~aa_recipe_manager.exceptions.UpstreamNotCachedError` when
            a step other than a target would have to compute.

    Returns:
        The :class:`ExecutionPlan`.
    """
    if regenerate not in REGENERATE_MODES:
        raise ValueError(
            f"regenerate must be one of {REGENERATE_MODES}, got {regenerate!r}"
        )
    targets = tuple(targets or ())
    force_steps = set(force_steps)
    check_step_ids(dag, targets, "run target")
    check_step_ids(dag, force_steps, "force step")
    if only and not targets:
        raise ValueError("run only needs at least one target")

    upstream = _step_upstream(dag)
    if targets:
        ancestry = target_ancestry(dag, targets)
        order = [sid for sid in dag.topological_order if sid in ancestry]
        untargeted = set(dag.topological_order) - ancestry
    else:
        order = list(dag.topological_order)
        untargeted = set()

    if checkpoints is None:
        must_run = set(order)
        if only:
            check_run_only(dag, targets, must_run, upstream)
        return ExecutionPlan(
            must_run=must_run,
            loadable=set(),
            marker_hits=set(),
            pruned=set(),
            blockers=[],
            untargeted=untargeted,
            targets=targets,
        )

    terminal, _intermediate = classify_steps(dag)
    recipe_output_steps = {
        output.step_id for output in (dag.recipe.outputs or {}).values()
    }

    # Pre-pass: which steps must regenerate their artifacts this run. Computed
    # up front so regen steps can be seeded as goals — otherwise an intermediate
    # data step's ``if-missing`` would never fire when its consumers are cached.
    # (Skipped under ``force``, which re-runs everything regardless.)
    regen: dict[str, bool] = {}
    if not force:
        for step_id in order:
            regen[step_id] = _should_regenerate(
                dag.nodes[step_id],
                step_id,
                mode=regenerate,
                checkpoints=checkpoints,
                outputs_loc=outputs_loc,
            )

    if targets:
        goal_steps = set(targets)
    else:
        goal_steps = {
            step_id
            for step_id in dag.topological_order
            if (
                step_id in terminal
                or dag.nodes[step_id].spec.sink
                or not dag.nodes[step_id].spec.outputs
                or step_id in recipe_output_steps
            )
        }
    needed: set[str] = set(goal_steps)
    needed.update(step_id for step_id, do in regen.items() if do)
    needed.update(force_steps & set(order))
    # A forced step's descendants recompute too: a cached descendant holds a
    # result computed from the old value. Only those the goals need run.
    forced = set(force_steps)
    downstream = _step_downstream(dag)
    stack = list(force_steps)
    while stack:
        for child in downstream.get(stack.pop(), ()):
            if child not in forced:
                forced.add(child)
                stack.append(child)
    forced &= set(order)

    must_run: set[str] = set()
    loadable: set[str] = set()
    marker_hits: set[str] = set()
    pruned: set[str] = set()

    for step_id in reversed(order):
        if step_id not in needed:
            pruned.add(step_id)
            continue

        node = dag.nodes[step_id]
        is_side_effect = node.spec.sink or not node.spec.outputs
        parents = upstream.get(step_id, set())

        if force or step_id in forced:
            must_run.add(step_id)
            needed.update(parents)
            continue

        if regen.get(step_id):
            # Regenerate the artifact: re-run (sinks render; data steps
            # recompute) and pull parents onto the frontier to feed the re-run.
            must_run.add(step_id)
            needed.update(parents)
            continue

        if not is_side_effect and checkpoints.has_checkpoint(step_id):
            loadable.add(step_id)
            continue

        if is_side_effect and checkpoints.has_marker(step_id):
            marker_hits.add(step_id)
            continue

        must_run.add(step_id)
        needed.update(parents)

    if only:
        check_run_only(dag, targets, must_run, upstream)

    # Compute which must-run intermediate steps are limiting the resume frontier.
    # These are steps that have no checkpoint but sit between a pruned/loadable
    # upstream and a goal step, meaning adding checkpoint:always to them would
    # let future runs skip more work. Regen and forced steps are excluded: they
    # re-run by intent, not because a checkpoint is missing.
    blockers: list[str] = [
        step_id
        for step_id in order
        if (
            step_id in must_run
            and step_id not in goal_steps
            and step_id not in forced
            and not regen.get(step_id)
            and not dag.nodes[step_id].spec.sink
            and dag.nodes[step_id].spec.outputs
        )
    ]

    return ExecutionPlan(
        must_run=must_run,
        loadable=loadable,
        marker_hits=marker_hits,
        pruned=pruned,
        blockers=blockers,
        untargeted=untargeted,
        targets=targets,
        forced=forced & must_run,
    )


def classify_steps(dag: PipelineDAG) -> tuple[set[str], set[str]]:
    """Partition a DAG's step ids into ``(terminal, intermediate)`` sets.

    A step is *intermediate* if any of its outputs is consumed by another
    step's input or param. All other steps are *terminal* (leaf nodes).
    Steps that produce no outputs (sinks) are treated as terminal because
    they have nothing worth distinguishing as intermediate.
    """
    consumed: set[str] = set()
    for edge in dag.edges:
        consumed.add(edge.source_step_id)
    terminal: set[str] = set()
    intermediate: set[str] = set()
    for step_id in dag.topological_order:
        if step_id in consumed:
            intermediate.add(step_id)
        else:
            terminal.add(step_id)
    return terminal, intermediate


def _resolve_recipe_mode(dag: PipelineDAG) -> CheckpointMode:
    hints = dag.recipe.execution
    if hints is not None and hints.checkpoint_mode is not None:
        return hints.checkpoint_mode
    return _DEFAULT_CHECKPOINT_MODE


def explicit_checkpoint_steps(dag: PipelineDAG) -> set[str]:
    """Step ids explicitly marked ``checkpoint: always`` or ``save`` in the recipe."""
    return {
        node.step.id
        for node in dag.nodes.values()
        if node.step.checkpoint in ("always", "save")
    }


def resolve_target_pins(
    dag: PipelineDAG,
    targets: Iterable[str],
    checkpoint_steps: Iterable[str] | None = None,
    *,
    checkpoints_enabled: bool = True,
) -> tuple[set[str], list[tuple[str | None, str]]]:
    """Add a run's targets to its checkpoint pins.

    A target is saved by the run that reaches it, so the next run can start
    from it. Sinks and steps without outputs have nothing to save and are left
    alone.

    Args:
        dag: The pipeline being run.
        targets: The run's targets, already checked to be steps.
        checkpoint_steps: Pins the caller asked for already.
        checkpoints_enabled: False when the run has no cache or checkpoints
            are disabled, in which case nothing can be saved.

    Returns:
        The combined pins, and ``(step_id or None, message)`` warnings for
        targets that will not be saved.
    """
    pins = set(checkpoint_steps or ())
    targets = list(targets)
    if targets and not checkpoints_enabled:
        return pins, [(None, "targets will not be saved: checkpoints are disabled")]
    warnings_out = []
    for step_id in targets:
        node = dag.nodes[step_id]
        if node.spec.sink or not node.spec.outputs:
            continue
        if node.step.checkpoint == "never":
            message = f"target {step_id} has checkpoint: never and will not be saved"
            warnings_out.append((step_id, message))
        else:
            pins.add(step_id)
    return pins, warnings_out


def resolve_checkpoint_policy(
    dag: PipelineDAG,
    *,
    mode: CheckpointMode | str | None = None,
    extra_step_ids: Iterable[str] | None = None,
) -> set[str]:
    """Return the set of step ids whose outputs should be persisted.

    Combines (in priority order):
        * per-step ``Step.checkpoint`` ("always" forces save even under mode=none,
          "save" checkpoints under all modes except none, "never" blocks)
        * ad-hoc ``extra_step_ids`` (force save)
        * the recipe / call-site ``mode``
            - ``eager``   : every step
            - ``explicit``: only steps marked ``checkpoint: always`` or ``save``
            - ``terminal``: only steps with no downstream consumers
            - ``none``    : empty set (but "always" still forces)

    Sink steps and steps with no declared outputs are excluded because they
    have nothing to persist. Unknown ids in ``extra_step_ids`` or ids that
    resolve to a sink / no-output step raise ``ValueError`` so user typos do
    not silently produce an empty pin.
    """
    effective_mode = mode or _resolve_recipe_mode(dag)
    if effective_mode not in {"eager", "explicit", "terminal", "none"}:
        raise ValueError(
            f"unknown checkpoint_mode {effective_mode!r}; expected one of "
            "'eager', 'explicit', 'terminal', 'none'"
        )
    extras = set(extra_step_ids or ())
    check_step_ids(dag, extras, "checkpoint pin")
    bad_pins = {
        sid
        for sid in extras
        if dag.nodes[sid].spec.sink or not dag.nodes[sid].spec.outputs
    }
    if bad_pins:
        raise ValueError(
            "cannot pin checkpoint on sink or no-output step(s): "
            f"{sorted(bad_pins)}"
        )
    terminal, _intermediate = classify_steps(dag)

    policy: set[str] = set()
    for step_id in dag.topological_order:
        node = dag.nodes[step_id]
        if node.spec.sink or not node.spec.outputs:
            continue
        per_step = node.step.checkpoint
        if per_step == "never":
            continue
        if per_step == "always" or step_id in extras:
            policy.add(step_id)
            continue
        if per_step == "save":
            # "save" respects mode=none (unlike "always"), but checkpoints
            # under all other modes
            if effective_mode in ("eager", "explicit"):
                policy.add(step_id)
            elif effective_mode == "terminal" and step_id in terminal:
                policy.add(step_id)
            # mode=none falls through without adding
            continue
        if effective_mode == "eager":
            policy.add(step_id)
        elif effective_mode == "terminal" and step_id in terminal:
            policy.add(step_id)
        # "explicit" and "none" fall through with no auto-include.
    return policy


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def _coerce_echodata_bool_attrs(echodata: Any) -> None:
    """Convert Python bool dataset attributes to int in-place on each DataTree node.

    Older versions of the netCDF4 C library reject the 'b1' (bool) dtype for
    group attributes (e.g., ``Provenance.is_combined``). Writing 0/1 integers
    is semantically equivalent for all downstream truthiness checks.

    EchoData.__getitem__ returns a *copy* via ``node.to_dataset()``, so we must
    write the modified dataset back through each DataTree node directly.
    """
    tree = getattr(echodata, "_tree", None)
    if tree is None:
        return
    for node in tree.subtree:
        ds = getattr(node, "dataset", None)
        if ds is None:
            continue
        changed = False
        new_attrs: dict[str, Any] = {}
        for key, val in ds.attrs.items():
            if type(val) is bool or (hasattr(val, "dtype") and val.dtype.kind == "b"):
                new_attrs[key] = int(val)
                changed = True
            else:
                new_attrs[key] = val
        if changed:
            node.dataset = ds.assign_attrs(new_attrs)


def _is_echodata(value: Any) -> bool:
    """Return True when ``value`` looks like an echopype ``EchoData``."""
    cls = value.__class__
    return cls.__name__ == "EchoData" and cls.__module__.startswith("echopype")


@contextmanager
def _zarr_write_warnings_suppressed():
    """Context manager that silences expected Zarr V3 interim warnings.

    Zarr V3 raises ``UnstableSpecificationWarning`` for fixed-length UTF-32
    string dtypes (used by echopype's EchoData metadata) and
    ``ZarrUserWarning`` for consolidated metadata, neither of which affects
    correctness for our read-back path.  These are suppressed at the write
    site rather than globally so that genuine zarr warnings elsewhere remain
    visible.
    """
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=".*FixedLengthUTF32.*",
            category=UserWarning,
        )
        warnings.filterwarnings(
            "ignore",
            message=".*Consolidated metadata.*",
            category=UserWarning,
        )
        yield


def _remove_existing_output(path: Path) -> None:
    """Remove an existing checkpoint artifact before rewriting it.

    On Windows, Zarr metadata replacement can fail when rewriting an existing
    local store in place. Clearing the prior artifact first keeps checkpoint
    saves idempotent across reruns.

    An ``onerror`` handler clears the read-only bit on any files that resist
    deletion (Windows sometimes marks zarr metadata files as read-only).
    """
    if not path.exists():
        return
    if path.is_dir():
        def _on_error(func: Any, fpath: Any, _exc_info: Any) -> None:
            os.chmod(fpath, stat.S_IWRITE)
            func(fpath)
        shutil.rmtree(path, onerror=_on_error)
        return
    try:
        path.unlink()
    except PermissionError:
        os.chmod(str(path), stat.S_IWRITE)
        path.unlink()


def _write_zarr_with_retry(
    write_fn: Any,
    zarr_path: Path,
    *,
    max_retries: int = 3,
    base_delay: float = 1.0,
) -> None:
    """Retry a zarr write on Windows PermissionError.

    zarr-python v3 uses atomic writes: data is written to a ``.partial``
    temporary file which is then renamed to the final path.  On Windows,
    antivirus software or the file-indexing service can transiently hold an
    exclusive lock on the ``.partial`` file between the write and rename
    steps, causing a ``PermissionError`` ([WinError 5]).  Retrying after a
    brief delay — with a full cleanup of any partially-written state — is
    the most robust mitigation without modifying zarr's storage internals.
    """
    last_exc: PermissionError | None = None
    for attempt in range(max_retries):
        _remove_existing_output(zarr_path)
        try:
            write_fn()
            return
        except PermissionError as exc:
            last_exc = exc
            if attempt < max_retries - 1:
                time.sleep(base_delay * (2 ** attempt))  # 1 s, 2 s
    raise last_exc  # type: ignore[misc]


def _checkpoint_output_category(
    value: Any,
    preferred_format: str,
) -> str:
    """Return the output subdirectory for a checkpointed value.

    A JSON-safe value is answered first, without importing xarray.
    """
    if _is_json_safe(value):
        return JSON_DATA_DIR

    import xarray as xr

    if _is_echodata(value):
        return ZARR_DATA_DIR if preferred_format == "zarr" else OTHER_DATA_DIR
    if isinstance(value, (xr.DataArray, xr.Dataset, xr.DataTree)):
        return ZARR_DATA_DIR if preferred_format == "zarr" else OTHER_DATA_DIR
    return OTHER_DATA_DIR


def _checkpoint_artifact_stem(out_name: str) -> str:
    """Return the on-disk artifact stem for a step output.

    Just the output name: the enclosing ``<step_id>/<hash>/<run_id>/`` path
    already identifies the step, so repeating the step id in the filename only
    consumes path length (which matters under Windows' MAX_PATH limit).
    """
    return out_name


def _would_pickle(value: Any, preferred_format: str) -> bool:
    """True when :func:`_serialize_output` would fall back to pickle.

    Mirrors the serialization dispatch without writing anything, so the
    tiered store can reject pickle-ineligible values *before* any artifact
    lands in the shared survey tier. A JSON-safe value is answered first,
    without importing xarray.
    """
    if _is_json_safe(value):
        return False

    import xarray as xr

    if _is_echodata(value) or isinstance(
        value, (xr.DataArray, xr.Dataset, xr.DataTree)
    ):
        return preferred_format == "pickle"
    return True


def _write_pickle(target: StorageLocation, value: Any) -> None:
    if target.is_local:
        _remove_existing_output(target.as_local_path())
    with target.open("wb") as fh:
        pickle.dump(value, fh)


# A remote zarr checkpoint can be written two ways (measured on a 2.8 MiB/s
# uplink, 398 MiB store): streaming ``to_zarr`` straight to gs:// ran at
# 0.9 MiB/s — a third of the link — because xarray writes chunks and the many
# small metadata objects mostly serially. Staging the store to local scratch and
# bulk-uploading it with ``fs.put(recursive=True)`` uploads every object
# concurrently (async) and hit 2.3 MiB/s, ~2.5x faster. Staging costs local disk
# equal to the (compressed) store, so it is gated by a size threshold: whole-
# survey stores that cannot fit on a low-disk workstation fall back to streaming.
_DEFAULT_STAGE_MAX_BYTES = 8 * 2**30  # 8 GiB of estimated uncompressed data
_STAGE_ENV_VAR = "AA_RECIPE_CHECKPOINT_STAGE_MAX_BYTES"


def _stage_threshold_bytes() -> int:
    """Max estimated *uncompressed* store size eligible for staged upload.

    Override with ``$AA_RECIPE_CHECKPOINT_STAGE_MAX_BYTES`` (bytes); ``0`` forces
    the streaming path for every remote write (no local scratch), which is the
    setting for a survey larger than local disk. The gate is on uncompressed
    ``nbytes``, so the disk actually used is smaller by the compression ratio.
    """
    raw = os.environ.get(_STAGE_ENV_VAR)
    if raw is None:
        return _DEFAULT_STAGE_MAX_BYTES
    try:
        return max(0, int(raw))
    except ValueError:
        return _DEFAULT_STAGE_MAX_BYTES


def _estimated_uncompressed_bytes(value: Any) -> int:
    """Best-effort logical size of a to-be-written store, without computing it.

    ``nbytes`` on a dask-backed Dataset is shape x dtype summed over variables —
    no data is materialized. Returns 0 when the size cannot be determined, which
    routes to streaming (the always-safe path)."""
    try:
        if _is_echodata(value):
            tree = getattr(value, "_tree", None)
            if tree is None:
                return 0
            total = 0
            for group_path in value.group_paths:
                ds = value[group_path]
                if ds is not None:
                    total += int(ds.nbytes)
            return total
        nbytes = getattr(value, "nbytes", None)
        return int(nbytes) if nbytes is not None else 0
    except Exception:
        return 0


def _should_stage(value: Any) -> bool:
    """True when ``value`` is small enough to stage-then-upload in parallel."""
    threshold = _stage_threshold_bytes()
    if threshold <= 0:
        return False
    size = _estimated_uncompressed_bytes(value)
    # size == 0 means "unknown"; stream rather than risk staging something huge.
    return 0 < size <= threshold


def _stage_parent_dir() -> str | None:
    """Local directory to stage a checkpoint under, honoring the run's own
    configured ``temp_dir`` instead of always falling back to the system
    default temp location.

    ``ExecutionContext.temp_dir`` is a plain ``Path`` when the run's temp_dir
    is local, or a ``StorageLocation`` when it's itself remote (e.g. a
    gs://-backed temp_dir) -- staging only makes sense against a local
    directory, so a remote (or unset) temp_dir falls back to
    ``tempfile.mkdtemp``'s own system-default resolution, same as before this
    existed.
    """
    temp_dir = get_execution_context().temp_dir
    if not isinstance(temp_dir, Path):
        return None
    temp_dir.mkdir(parents=True, exist_ok=True)
    return str(temp_dir)


def _staged_remote_zarr(target: StorageLocation, write_to_path: Any) -> None:
    """Write a zarr store to local scratch, then bulk-upload it in parallel.

    ``write_to_path(local_path)`` must write the store to a local ``Path`` using
    the *same* encoding the streaming writer would, so the uploaded bytes (and
    the reloaded result) are identical — only the transport differs.

    The scratch write is a *local* zarr write, so it needs the same Windows
    PermissionError retry a local checkpoint target gets; see
    ``_write_zarr_with_retry``. Streaming to a bucket never hit this because
    object stores have no rename step.
    """
    import tempfile

    scratch = Path(tempfile.mkdtemp(prefix="aa_recipe_ckpt_", dir=_stage_parent_dir()))
    try:
        local_store = scratch / target.name
        _write_zarr_with_retry(lambda: write_to_path(local_store), local_store)
        # fsspec's recursive put runs the per-object uploads concurrently on the
        # gcsfs event loop — the whole point of staging.
        target.fs.put(str(local_store), target.fs_path, recursive=True)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def _write_tree_consolidated_once(tree: Any, store: Any, **to_zarr_kwargs: Any) -> None:
    """Write a DataTree to zarr, consolidating its metadata exactly once.

    ``DataTree.to_zarr(consolidated=True)`` consolidates far more than it looks:
    xarray hands ``consolidate_on_close`` down to every child store, and each
    child consolidates the *root* store, so the root ``.zmetadata`` is rewritten
    once per node — eight times for an EchoData tree. Locally that is eight
    rename-into-place operations on the same freshly-written file, which is what
    makes the Windows ``PermissionError`` rename race easy to hit; remotely it is
    that many redundant full-store consolidations over the wire.

    Writing unconsolidated and consolidating once at the end produces a
    byte-identical store (the last of those repeated consolidations already
    covered the whole tree), so this is purely the redundancy removed.

    Consolidating through the store handle ``to_zarr`` returns — rather than
    reopening by URL — keeps the caller's credentials and filesystem without
    re-plumbing ``storage_options``.
    """
    import zarr

    zarr_store = tree.to_zarr(
        store, mode="w", zarr_format=2, consolidated=False, **to_zarr_kwargs
    )
    zarr.consolidate_metadata(zarr_store.zarr_group.store, zarr_format=2)


def _write_zarr(
    target: StorageLocation,
    write_local: Any,
    write_remote: Any,
    stage_writer: Any = None,
) -> None:
    """Write a zarr store locally (with Windows retry) or remotely.

    Remotely: stage-then-parallel-upload when ``stage_writer`` is provided (the
    caller decided the store fits local disk), else stream ``write_remote``
    straight to the bucket.
    """
    if target.is_local:
        _write_zarr_with_retry(write_local, target.as_local_path())
        return
    target.rm()
    with _zarr_write_warnings_suppressed():
        if stage_writer is not None:
            _staged_remote_zarr(target, stage_writer)
        else:
            write_remote()


_DEFAULT_CHUNK_TARGET_BYTES = 128 * 2**20
_CHUNK_TARGET_ENV_VAR = "AA_RECIPE_ZARR_CHUNK_TARGET_BYTES"


def _chunk_target_bytes() -> int:
    """Byte budget for one rechunked block. ``0`` disables the cap.

    Override with ``$AA_RECIPE_ZARR_CHUNK_TARGET_BYTES``.
    """
    raw = os.environ.get(_CHUNK_TARGET_ENV_VAR)
    if raw is None:
        return _DEFAULT_CHUNK_TARGET_BYTES
    try:
        return max(0, int(raw))
    except ValueError:
        return _DEFAULT_CHUNK_TARGET_BYTES


def _slice_bytes(ds: Any, dim: str) -> int:
    """In-memory cost of one index along ``dim``, in the worst variable carrying it.

    Measured against each variable's *chunk* extent in the other dimensions
    rather than its full shape, since that is what a single block actually
    materializes.
    """
    worst = 0
    for var in ds.variables.values():
        if var.chunks is None or dim not in var.dims:
            continue
        row = var.dtype.itemsize
        for other, other_chunks in zip(var.dims, var.chunks):
            if other != dim:
                row *= max(other_chunks)
        worst = max(worst, row)
    return worst


#: Encoding keys that describe how a text variable was stored.
_TEXT_ENCODING_KEYS = ("dtype", "filters", "object_codec", "compressor", "compressors")


def _clear_text_encoding(ds: Any) -> Any:
    """Drop the stored format encoding of text variables before a Zarr write.

    A variable read from a Zarr store keeps that store's encoding, and an op
    that rebuilds it carries it on. Newer xarray reads text as numpy's
    ``StringDType``, so a ``channel`` coordinate read from one checkpoint and
    passed through compute_MVBS arrives here with a variable length UTF-8
    filter in its encoding. A Zarr v2 write of the two together records a fixed
    width dtype beside that filter, and zarr then cannot read the metadata
    back. xarray picks a correct encoding for text when none is given.

    Returns ``ds`` unchanged when no text variable carries such keys, else a
    shallow copy with them removed. Works on a Dataset or a DataTree, whose
    nodes are cleared alike.
    """
    if not any(
        _stale_text(var) for node in _nodes(ds) for var in node.variables.values()
    ):
        return ds
    ds = ds.copy()
    for node in _nodes(ds):
        for var in node.variables.values():
            if _stale_text(var):
                var.encoding = {
                    key: value
                    for key, value in var.encoding.items()
                    if key not in _TEXT_ENCODING_KEYS
                }
    return ds


def _nodes(value: Any) -> list[Any]:
    """The nodes of a DataTree, or a Dataset as the only node."""
    return list(value.subtree) if hasattr(value, "subtree") else [value]


def _stale_text(var: Any) -> bool:
    """Whether a variable is text carrying stored format encoding keys."""
    return var.dtype.kind in "OSUT" and any(
        key in var.encoding for key in _TEXT_ENCODING_KEYS
    )


def _zarr_uniform_chunks(ds: Any) -> Any:
    """Rechunk a Dataset's dask arrays so every dimension is Zarr-writable.

    Zarr requires each dimension's chunks to be uniform except for a final
    chunk no larger than the first. Dask arrays coming out of coarsen/reindex
    style ops (e.g. echopype's ``remove_background_noise``) routinely violate
    this: a dimension ends up chunked ``(103, ..., 105)`` - final chunk *larger*
    than the first - or with ragged interior blocks. When such a variable has no
    target ``encoding['chunks']`` to align against, neither ``align_chunks=True``
    nor ``safe_chunks=False`` rescues the write (verified against xarray
    2026.4), so ``to_zarr`` raises "Final chunk of Zarr array must be the same
    size or smaller than the first".

    For each offending dimension this rechunks to that dimension's largest
    current block, capped so one block stays within :func:`_chunk_target_bytes`.
    The cap is what makes an N-way fan-in safe: a survey merged from thousands
    of per-file stores has one block per file along the concat dimension, so the
    uncapped rule would size every block after the single longest file in the
    cruise and the write would then hold that much per in-flight task. The cap
    does not bind on the coarsen case above, whose blocks are already small.

    Well-formed variables and eager, non-dask data are left untouched; returns
    ``ds`` unchanged when nothing needs fixing.
    """
    problem_dims: dict[str, int] = {}
    for var in ds.variables.values():
        if var.chunks is None:  # eager (numpy-backed) variable
            continue
        for dim, dim_chunks in zip(var.dims, var.chunks):
            if len(dim_chunks) <= 1:
                continue
            first = dim_chunks[0]
            interior_uniform = all(c == first for c in dim_chunks[:-1])
            if not interior_uniform or dim_chunks[-1] > first:
                problem_dims[dim] = max(problem_dims.get(dim, 0), max(dim_chunks))
    if not problem_dims:
        return ds
    target = _chunk_target_bytes()
    if target:
        for dim, length in problem_dims.items():
            per_index = _slice_bytes(ds, dim)
            if per_index:
                problem_dims[dim] = max(1, min(length, target // per_index))
    return ds.chunk(problem_dims)


def _serialize_output(
    value: Any,
    base: StorageLocation,
    preferred_format: str = "zarr",
) -> tuple[StorageLocation, str]:
    """Write ``value`` to storage, returning the target location and a format tag.

    ``base`` is the extension-less artifact location (category dir + stem);
    the chosen format appends its extension.

    Dispatch order:
    1. JSON-safe    → json  (always, regardless of preferred_format)
    2. EchoData  → echodata_zarr (default) / echodata_netcdf / pickle
    3. xr.DataArray → zarr_da / netcdf_da / pickle  (wrapped in single-var Dataset)
    4. xr.Dataset   → zarr / netcdf / pickle
    5. fallback     → pickle

    No JSON-safe value is one of the other kinds, and it is written without
    importing xarray.
    """

    def _target(suffix: str) -> StorageLocation:
        return base.parent / f"{base.name}{suffix}"

    if _is_json_safe(value):
        target = _target(".json")
        if target.is_local:
            _remove_existing_output(target.as_local_path())
        target.write_text(json.dumps(value, indent=2, default=str))
        return target, "json"

    import xarray as xr

    # xarray/zarr reject an *empty* storage_options dict ("provided but unused");
    # pass None in that case. echopype's to_zarr takes a dict (default {}).
    storage_options: dict[str, Any] = dict(base.storage_options)
    xr_storage_options = storage_options or None

    if _is_echodata(value):
        if preferred_format == "netcdf":
            target = _target(".nc")
            nc_path = target.as_local_path()
            _remove_existing_output(nc_path)
            _coerce_echodata_bool_attrs(value)
            value.to_netcdf(save_path=nc_path, compress=False, overwrite=True)
            return target, "echodata_netcdf"
        if preferred_format == "pickle":
            target = _target(".pkl")
            _write_pickle(target, value)
            return target, "pickle"
        # default: zarr
        target = _target(".zarr")

        def _write_echodata_local() -> None:
            with _zarr_write_warnings_suppressed():
                value.to_zarr(
                    save_path=target.as_local_path(),
                    overwrite=True,
                    compress=False,
                    zarr_format=2,
                )

        # echopype's EchoData.to_zarr cannot write to a remote store: its
        # save_file() hands the protocol-stripped fsspec mapper root
        # (e.g. "bucket/key.zarr") to xarray.to_zarr with no filesystem, so a
        # gs:// save_path silently becomes a LOCAL relative write. echopype backs
        # EchoData with an xarray DataTree, so we write that tree directly.
        # The store is consolidated so the downstream open_converted reopens with
        # one request instead of listing every key (much faster over high-latency
        # object storage); see _write_tree_consolidated_once for why that is done
        # in one pass rather than via consolidated=True.
        tree = getattr(value, "_tree", None)

        def _write_tree_to(path: Any) -> None:
            _write_tree_consolidated_once(tree, str(path))

        def _write_echodata_remote() -> None:
            # Streaming path (no scratch): xarray streams the tree chunk-by-chunk
            # from the (lazy) source stores straight to the bucket — bounded
            # memory, no local copy. The fallback for tree-less EchoData-likes
            # (e.g. test stubs) always stages.
            if tree is not None:
                _write_tree_consolidated_once(
                    tree, target.url, storage_options=xr_storage_options
                )
                return
            import tempfile

            scratch = Path(
                tempfile.mkdtemp(
                    prefix="aa_recipe_echodata_", dir=_stage_parent_dir()
                )
            )
            try:
                local_store = scratch / target.name
                value.to_zarr(
                    save_path=local_store,
                    overwrite=True,
                    compress=False,
                    zarr_format=2,
                )
                target.fs.put(str(local_store), target.fs_path, recursive=True)
            finally:
                shutil.rmtree(scratch, ignore_errors=True)

        # Stage-then-parallel-upload when the tree fits local disk; else stream.
        stage = _write_tree_to if (tree is not None and _should_stage(value)) else None
        _write_zarr(target, _write_echodata_local, _write_echodata_remote, stage)
        return target, "echodata_zarr"

    if isinstance(value, xr.DataArray):
        ds = value.to_dataset(name="_da")
        if preferred_format == "netcdf":
            target = _target(".nc")
            nc_path = target.as_local_path()
            _remove_existing_output(nc_path)
            ds.to_netcdf(str(nc_path))
            return target, "netcdf_da"
        if preferred_format == "pickle":
            target = _target(".pkl")
            _write_pickle(target, value)
            return target, "pickle"
        # default: zarr
        target = _target(".zarr")
        ds = _zarr_uniform_chunks(_clear_text_encoding(ds))

        def _write_da_local() -> None:
            with _zarr_write_warnings_suppressed():
                ds.to_zarr(
                    str(target.as_local_path()),
                    mode="w",
                    compute=True,
                    align_chunks=True,
                    zarr_format=2,
                )

        def _write_da_remote() -> None:
            ds.to_zarr(
                target.url,
                mode="w",
                compute=True,
                align_chunks=True,
                zarr_format=2,
                storage_options=xr_storage_options,
            )

        def _stage_da(path: Any) -> None:
            ds.to_zarr(
                str(path), mode="w", compute=True, align_chunks=True,
                zarr_format=2,
            )

        stage = _stage_da if _should_stage(value) else None
        _write_zarr(target, _write_da_local, _write_da_remote, stage)
        return target, "zarr_da"

    if isinstance(value, xr.DataTree):
        # A tree of groups rather than one flat store: an echogram pyramid is a
        # node per level, and the viewer reads those subgroups directly. Written
        # unconsolidated and consolidated once for the reason
        # _write_tree_consolidated_once gives.
        if preferred_format == "pickle":
            target = _target(".pkl")
            _write_pickle(target, value)
            return target, "pickle"

        target = _target(".zarr")
        value = _clear_text_encoding(value)

        def _write_tree_local() -> None:
            with _zarr_write_warnings_suppressed():
                _write_tree_consolidated_once(value, str(target.as_local_path()))

        def _write_tree_remote() -> None:
            _write_tree_consolidated_once(
                value, target.url, storage_options=xr_storage_options
            )

        def _stage_tree(path: Any) -> None:
            with _zarr_write_warnings_suppressed():
                _write_tree_consolidated_once(value, str(path))

        stage = _stage_tree if _should_stage(value) else None
        _write_zarr(target, _write_tree_local, _write_tree_remote, stage)
        return target, "zarr_tree"

    if isinstance(value, xr.Dataset):
        if preferred_format == "netcdf":
            target = _target(".nc")
            nc_path = target.as_local_path()
            _remove_existing_output(nc_path)
            value.to_netcdf(str(nc_path))
            return target, "netcdf"
        if preferred_format == "pickle":
            target = _target(".pkl")
            _write_pickle(target, value)
            return target, "pickle"
        # default: zarr
        target = _target(".zarr")
        ds = _zarr_uniform_chunks(_clear_text_encoding(value))

        def _write_ds_local() -> None:
            with _zarr_write_warnings_suppressed():
                ds.to_zarr(
                    str(target.as_local_path()),
                    mode="w",
                    compute=True,
                    align_chunks=True,
                    zarr_format=2,
                )

        def _write_ds_remote() -> None:
            ds.to_zarr(
                target.url,
                mode="w",
                compute=True,
                align_chunks=True,
                zarr_format=2,
                storage_options=xr_storage_options,
            )

        def _stage_ds(path: Any) -> None:
            ds.to_zarr(
                str(path), mode="w", compute=True, align_chunks=True,
                zarr_format=2,
            )

        stage = _stage_ds if _should_stage(value) else None
        _write_zarr(target, _write_ds_local, _write_ds_remote, stage)
        return target, "zarr"

    target = _target(".pkl")
    _write_pickle(target, value)
    return target, "pickle"


def _is_json_safe(value: Any) -> bool:
    if isinstance(value, (str, int, float, bool, type(None))):
        return True
    if isinstance(value, (list, tuple)):
        return all(_is_json_safe(item) for item in value)
    if isinstance(value, dict):
        return all(
            isinstance(k, str) and _is_json_safe(v) for k, v in value.items()
        )
    return False


#: Most bytes of one remote Zarr store kept by :func:`_read_once_store`.
_READ_ONCE_MAX_BYTES = 512 * 2**20


def _read_once_store(loc: StorageLocation, storage_options: Any) -> Any:
    """A remote Zarr store whose chunks are downloaded once, or None.

    Lazy data is read again by every compute on it, and a per-file chain
    computes several times on one file's Sv. Chunks stay in memory, compressed,
    as they are first read, so a chain that turns out to need no data downloads
    none. None when the installed zarr has no cache store, or one this code
    cannot build: it is an experimental zarr API, and a load without it is
    only slower.
    """
    try:
        from zarr.experimental.cache_store import CacheStore
        from zarr.storage import FsspecStore, MemoryStore

        return CacheStore(
            FsspecStore.from_url(
                loc.url, storage_options=dict(storage_options or {}), read_only=True
            ),
            cache_store=MemoryStore(),
            max_size=_READ_ONCE_MAX_BYTES,
        )
    except Exception:
        return None


def _open_read_once(loc: StorageLocation, storage_options: Any) -> Any:
    """Open a remote Zarr dataset through :func:`_read_once_store`, or None."""
    store = _read_once_store(loc, storage_options)
    if store is None:
        return None
    import xarray as xr

    try:
        return xr.open_dataset(store, engine="zarr", chunks={})
    except Exception:
        return None


def _deserialize_output(
    loc: StorageLocation, fmt: str, *, keep_reads: bool = False
) -> Any:
    # None (not an empty dict) when there are no options: xarray/zarr and
    # echopype reject an empty storage_options dict as "provided but unused".
    remote_options = None if loc.is_local else (dict(loc.storage_options) or None)

    if fmt == "echodata_netcdf":
        from echopype.echodata.echodata import EchoData

        return EchoData.from_file(str(loc.as_local_path()))
    if fmt == "echodata_zarr":
        import echopype as ep

        if loc.is_local:
            return ep.open_converted(str(loc.as_local_path()), chunks={})
        return ep.open_converted(loc.url, chunks={}, storage_options=remote_options)
    if fmt == "netcdf":
        import xarray as xr

        return xr.open_dataset(str(loc.as_local_path()))
    if fmt == "netcdf_da":
        import xarray as xr

        return xr.open_dataset(str(loc.as_local_path()))["_da"]
    if fmt in ("zarr", "zarr_da") and keep_reads and not loc.is_local:
        ds = _open_read_once(loc, remote_options)
        if ds is not None:
            return ds["_da"] if fmt == "zarr_da" else ds
    if fmt == "zarr":
        import xarray as xr

        if loc.is_local:
            return xr.open_dataset(str(loc.as_local_path()), engine="zarr", chunks={})
        return xr.open_dataset(
            loc.url,
            engine="zarr",
            chunks={},
            backend_kwargs={"storage_options": remote_options},
        )
    if fmt == "zarr_tree":
        import xarray as xr

        if loc.is_local:
            return xr.open_datatree(
                str(loc.as_local_path()), engine="zarr", chunks={}
            )
        return xr.open_datatree(
            loc.url,
            engine="zarr",
            chunks={},
            backend_kwargs={"storage_options": remote_options},
        )
    if fmt == "zarr_da":
        import xarray as xr

        if loc.is_local:
            return xr.open_dataset(
                str(loc.as_local_path()), engine="zarr", chunks={}
            )["_da"]
        return xr.open_dataset(
            loc.url,
            engine="zarr",
            chunks={},
            backend_kwargs={"storage_options": remote_options},
        )["_da"]
    if fmt == "json":
        return json.loads(loc.read_text())
    if fmt == "pickle":
        with loc.open("rb") as fh:
            return pickle.load(fh)
    raise ValueError(f"unknown checkpoint format: {fmt!r}")


# ---------------------------------------------------------------------------
# CheckpointManager
# ---------------------------------------------------------------------------


@dataclass
class _StepCacheMeta:
    """Checkpoint sidecar (schema v2, content-addressed).

    The sidecar is the *commit point* of a cache entry: it is written last
    (after all artifacts), so an entry without its sidecar is invisible.
    ``outputs`` paths are relative to the entry's ``<hash>`` directory and
    start with the writing run's ``run_id`` segment.
    """

    step_id: str
    step_hash: str
    #: out_name -> {"path": str, "format": str}, with "null": True added for
    #: an output saved as None.
    outputs: dict[str, dict[str, Any]]
    marker: bool = False
    schema_version: int = CACHE_META_SCHEMA_VERSION
    run_id: str | None = None
    created_at: str | None = None
    recipe: dict[str, str] | None = None  # {"name": ..., "version": ...}
    fingerprint_payload: dict[str, Any] | None = None  # powers explain-cache
    provenance_ref: str | None = None  # curated survey-tier entries only
    #: User-facing artifact paths this step wrote, relative to the run's
    #: outputs directory (e.g. ``images/plot_sv_clean.png``). ``None`` means the
    #: entry predates artifact recording (unverifiable -> regenerate); ``[]``
    #: means the step ran and emitted nothing (verifiably present). Stored
    #: relative so the list stays portable across users/machines/tiers.
    artifacts: list[str] | None = None
    #: Per-instance addressing (Stage 8 map_over/sweep). ``instance_index`` is
    #: the ordinal within the fan-out; ``instance_discriminator`` records the
    #: content (sweep params / mapped item) folded into ``step_hash`` so
    #: ``explain-cache`` can show which instance an entry belongs to. ``None``
    #: on ordinary (non-fanned-out) step entries.
    instance_index: int | None = None
    instance_discriminator: dict[str, Any] | None = None
    #: The raw input files the writing run read (``RawInputsRecord`` dumped to a
    #: dict). Stamped on every entry written after the reader step resolves, so a
    #: later run that hits this entry — including a user extending a survey cache
    #: — can recover what raw files produced it. ``None`` on entries written
    #: before the list was known (e.g. the reader's own entry).
    raw_inputs: dict[str, Any] | None = None
    #: Set on an alias: a sidecar whose outputs are the artifacts of the entry
    #: at this hash, saved under the earlier pipeline input rule (see
    #: :meth:`CheckpointManager.write_alias`).
    earlier_hash: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> _StepCacheMeta:
        # Tolerant reader: accept v2, v1 (step_hash, no schema_version), and
        # pre-v1 (recipe_hash only) sidecars. Missing new fields -> defaults.
        step_hash = data.get("step_hash") or data.get("recipe_hash", "")
        artifacts = data.get("artifacts")
        return cls(
            step_id=data["step_id"],
            step_hash=step_hash,
            outputs=data.get("outputs", {}),
            marker=bool(data.get("marker", False)),
            schema_version=int(data.get("schema_version", 1)),
            run_id=data.get("run_id"),
            created_at=data.get("created_at"),
            recipe=data.get("recipe"),
            fingerprint_payload=data.get("fingerprint_payload"),
            provenance_ref=data.get("provenance_ref"),
            artifacts=list(artifacts) if artifacts is not None else None,
            instance_index=data.get("instance_index"),
            instance_discriminator=data.get("instance_discriminator"),
            raw_inputs=data.get("raw_inputs"),
            earlier_hash=data.get("earlier_hash"),
        )

    def to_dict(self) -> dict[str, Any]:
        data = {
            "schema_version": self.schema_version,
            "step_id": self.step_id,
            "step_hash": self.step_hash,
            "marker": self.marker,
            "run_id": self.run_id,
            "created_at": self.created_at,
            "recipe": self.recipe,
            "outputs": self.outputs,
            "fingerprint_payload": self.fingerprint_payload,
            "provenance_ref": self.provenance_ref,
            "artifacts": self.artifacts,
            "instance_index": self.instance_index,
            "instance_discriminator": self.instance_discriminator,
            "raw_inputs": self.raw_inputs,
        }
        if self.earlier_hash is not None:
            data["earlier_hash"] = self.earlier_hash
        return data


class CheckpointManager:
    """Read/write content-addressed step checkpoints under a cache root.

    Entries are addressed by ``<step_id>/<hash[:8]>`` (see
    :func:`compute_step_fingerprints` and :func:`entry_dir_parts`)::

        <root>/<step_id>/<hash[:8]>/meta.json                # commit point
        <root>/<step_id>/<hash[:8]>/<run_id>/<zarr|json|other>/<out_name>.<ext>

    The step id sits at the top level so the cache is browsable by step name;
    the short hash component disambiguates different computations of the same
    step (e.g. different params) and keeps paths under Windows' MAX_PATH. The
    *full* step hash is stored in the sidecar and validated on every read, so
    content is still addressed by the full hash — identical computations of the
    *same* step dedupe naturally across recipes, users, and recipe versions
    (two *differently named* steps with an identical computation no longer
    share one entry — an accepted trade for browsability). The human-facing
    context (recipe name, output formats, fingerprint payload) lives *inside*
    the ``meta.json`` sidecar.
    The sidecar is written last (artifacts first), so a partially written
    entry is invisible; per-``run_id`` artifact directories mean concurrent
    writers of the same entry never share object keys.

    ``user_cache_dir`` may be a local path or an fsspec URL (e.g. ``gs://bucket/
    users/me/cache``). Artifact paths in sidecars are relative to the entry
    directory (POSIX separators) so a cache prefix is relocatable;
    absolute/URL entries are honored as external references.

    Legacy (v1) step_id-addressed caches are *not* readable by this layout —
    they simply miss and can be removed with ``clean(mode="all")``.
    """

    def __init__(
        self,
        user_cache_dir: str | Path | StorageLocation,
        hashes: dict[str, str],
        *,
        preferred_format: CheckpointFormat | str = "zarr",
        storage_options: Mapping[str, Any] | None = None,
        payloads: Mapping[str, dict[str, Any]] | None = None,
        run_id: str | None = None,
        recipe_info: Mapping[str, str] | None = None,
        provenance_ref: str | None = None,
    ) -> None:
        self.location = StorageLocation.parse(user_cache_dir, storage_options)
        if not self.location.is_local and str(preferred_format) == "netcdf":
            raise ValueError(
                "checkpoint_format='netcdf' requires a local user_cache_dir "
                "(HDF5 needs seekable writes); use 'zarr' or a local cache "
                f"instead of {self.location.url!r}"
            )
        self.user_cache_dir = self.location.as_context_value()
        self._hashes = dict(hashes)
        self.preferred_format = preferred_format
        self._payloads = dict(payloads) if payloads else {}
        self.run_id = run_id or generate_run_id()
        self._recipe_info = dict(recipe_info) if recipe_info else None
        self.provenance_ref = provenance_ref

    # -- addressing ---------------------------------------------------------

    def _entry_dir(self, step_id: str, step_hash: str) -> StorageLocation:
        """Content-addressed entry directory for a step.

        Addressed by ``<step_id>/<hash[:16]>`` (:func:`entry_dir_parts`) so the
        cache is browsable by step name while the path stays short on Windows;
        the full hash is validated from the sidecar on read.
        """
        step_dir, key = entry_dir_parts(step_id, step_hash)
        return self.location / step_dir / key

    @property
    def hashes(self) -> dict[str, str]:
        """The hash each step's entry is addressed by, by step id."""
        return dict(self._hashes)

    def use_hash(self, step_id: str, step_hash: str) -> None:
        """Address ``step_id``'s entry by ``step_hash`` from now on."""
        self._hashes[step_id] = step_hash

    def _require_hash(self, step_id: str) -> str:
        step_hash = self._hashes.get(step_id)
        if not step_hash:
            raise ValueError(
                f"no step hash known for {step_id!r}; content-addressed "
                "checkpoints cannot be written without one"
            )
        return step_hash

    def _meta_path(
        self, step_id: str, step_hash: str | None = None
    ) -> StorageLocation | None:
        step_hash = step_hash or self._hashes.get(step_id)
        if not step_hash:
            return None
        return self._entry_dir(step_id, step_hash) / META_FILENAME

    def entry_keys(self, step_id: str) -> set[str]:
        """Hash key directory names held under the step's directory.

        Read from a one level listing, which is how the instances of a fanned
        out step are counted without a probe per instance. A key's presence
        does not prove a committed entry: the sidecar is written last, so an
        interrupted write also leaves its key behind.
        """
        step_dir = self.location / _sanitize_component(step_id)
        return {loc.name for loc in step_dir.listdir()}

    def _iter_meta_paths(self) -> list[StorageLocation]:
        """All entry sidecars under this root (any recipe), sorted for determinism."""
        if not self.location.exists():
            return []
        return sorted(
            self.location.glob(f"*/*/{META_FILENAME}"), key=lambda loc: str(loc)
        )

    def _artifact_location(
        self, meta: _StepCacheMeta, entry_path: str
    ) -> StorageLocation:
        """Resolve a sidecar ``path`` entry: relative joins onto the entry's
        hash directory; absolute paths and URLs (external) are used as-is."""
        if is_remote_url(entry_path) or Path(entry_path).is_absolute():
            return StorageLocation.parse(entry_path, self.location.storage_options)
        return self._entry_dir(meta.step_id, meta.step_hash) / entry_path

    def _read_meta(
        self, step_id: str, step_hash: str | None = None
    ) -> _StepCacheMeta | None:
        loc = self._meta_path(step_id, step_hash)
        if loc is None or not loc.exists():
            return None
        try:
            data = json.loads(loc.read_text())
        except (OSError, json.JSONDecodeError):
            return None
        return _StepCacheMeta.from_dict(data)

    # -- reads --------------------------------------------------------------

    def has_checkpoint(self, step_id: str, *, instance_hash: str | None = None) -> bool:
        return self._checkpoint_meta(step_id, instance_hash) is not None

    def _checkpoint_meta(
        self, step_id: str, instance_hash: str | None = None
    ) -> _StepCacheMeta | None:
        """The sidecar of the step's checkpoint, None unless it is complete."""
        expected = instance_hash or self._hashes.get(step_id)
        meta = self._read_meta(step_id, expected)
        if meta is None or meta.marker:
            return None
        # The entry was found *at* the hash address; the sidecar comparison
        # stays as a corruption guard.
        if expected is None or meta.step_hash != expected:
            return None
        for entry in meta.outputs.values():
            if not self._artifact_location(meta, entry["path"]).exists():
                return None
        return meta

    def saved_as_none(
        self, step_id: str, *, instance_hash: str | None = None
    ) -> bool | None:
        """Whether the step's checkpoint holds None for every output.

        Returns:
            None when there is no checkpoint. False when an output holds a
            value, and for an entry saved before sidecars recorded which
            outputs are None, since it cannot show what it holds.
        """
        meta = self._checkpoint_meta(step_id, instance_hash)
        if meta is None:
            return None
        return bool(meta.outputs) and all(
            entry.get("null") is True for entry in meta.outputs.values()
        )

    def has_marker(self, step_id: str) -> bool:
        """Return True when a hash-matching *side-effect* marker exists.

        Markers are written by :meth:`save_marker` for sink / no-output steps
        that produce on-disk side effects (e.g. plots) rather than cacheable
        return values. A matching marker means the step already ran for the
        current per-step hash, so its side-effect outputs should already exist
        on disk and the step can be skipped.
        """
        meta = self._read_meta(step_id)
        if meta is None or not meta.marker:
            return False
        expected = self._hashes.get(step_id)
        return expected is not None and meta.step_hash == expected

    def load(
        self,
        step_id: str,
        *,
        instance_hash: str | None = None,
        keep_reads: bool = False,
    ) -> dict[str, Any]:
        """Load a saved step's outputs, Zarr data lazily.

        Args:
            step_id: The step.
            instance_hash: The instance of a mapped step, or None.
            keep_reads: Keep each remote Zarr chunk in memory once it is read
                (see :func:`_read_once_store`). For a result that is computed
                on several times and then dropped.
        """
        expected = instance_hash or self._hashes.get(step_id)
        meta = self._read_meta(step_id, expected)
        if meta is None:
            raise FileNotFoundError(f"no checkpoint metadata for step {step_id!r}")
        if expected is None or meta.step_hash != expected:
            raise ValueError(
                f"checkpoint for step {step_id!r} was written from a "
                "different recipe (step-hash mismatch)"
            )
        loaded: dict[str, Any] = {}
        for out_name, entry in meta.outputs.items():
            loaded[out_name] = _deserialize_output(
                self._artifact_location(meta, entry["path"]),
                entry["format"],
                keep_reads=keep_reads,
            )
        return loaded

    def load_json(self, step_id: str, *, instance_hash: str) -> dict[str, Any] | None:
        """Load an instance of a mapped step whose outputs are all saved as JSON.

        Returns:
            The outputs, or None when the entry is missing or holds an output
            saved in another format.
        """
        meta = self._read_meta(step_id, instance_hash)
        if meta is None or meta.step_hash != instance_hash:
            return None
        if any(entry["format"] != "json" for entry in meta.outputs.values()):
            return None
        return {
            out_name: _deserialize_output(
                self._artifact_location(meta, entry["path"]), "json"
            )
            for out_name, entry in meta.outputs.items()
        }

    def artifact_urls(
        self, step_id: str, *, instance_hash: str | None = None
    ) -> dict[str, str]:
        """Absolute artifact locations for a cached step (for run manifests).

        Args:
            step_id: The step.
            instance_hash: One instance's hash for a fanned out step (default:
                the step's current hash).

        Returns:
            Output name to location, empty when there is no entry.
        """
        meta = self._read_meta(step_id, instance_hash)
        if meta is None:
            return {}
        return {name: self.artifact_url(meta, name) for name in meta.outputs}

    def artifact_url(self, meta: _StepCacheMeta, output: str) -> str:
        """Absolute location of one output recorded in a sidecar.

        Args:
            meta: The entry's sidecar, as :meth:`read_meta` returns it.
            output: The output name.

        Returns:
            A local path or a URL, as :class:`StorageLocation` spells it.
        """
        return str(self._artifact_location(meta, meta.outputs[output]["path"]))

    def read_meta(
        self, step_id: str, step_hash: str | None = None
    ) -> _StepCacheMeta | None:
        """Public tolerant sidecar read (None when absent/corrupt).

        Args:
            step_id: The step.
            step_hash: The entry's hash, an instance hash for one instance of
                a fanned out step (default: the step's current hash).
        """
        return self._read_meta(step_id, step_hash)

    def recorded_artifacts(self, step_id: str) -> list[str] | None:
        """User-facing artifact paths recorded for a hash-matching entry.

        Returns the sidecar's ``artifacts`` list (paths relative to the outputs
        dir) for the entry addressed by this step's current hash, or ``None``
        when there is no matching entry or the entry predates artifact
        recording. A returned ``[]`` means the step ran and emitted nothing.
        """
        meta = self._read_meta(step_id)
        if meta is None:
            return None
        expected = self._hashes.get(step_id)
        if expected is None or meta.step_hash != expected:
            return None
        return meta.artifacts

    def iter_entries(self) -> list[tuple[StorageLocation, _StepCacheMeta]]:
        """Every parseable sidecar under this root (any recipe, any hash).

        Powers ``explain-cache``: under content addressing a miss is simply an
        absent key, so explaining one means scanning sidecars for entries with
        a matching ``step_id`` and diffing their stored fingerprint payloads
        against the recomputed ones.
        """
        entries: list[tuple[StorageLocation, _StepCacheMeta]] = []
        for meta_loc in self._iter_meta_paths():
            try:
                data = json.loads(meta_loc.read_text())
            except (OSError, json.JSONDecodeError):
                continue
            entries.append((meta_loc, _StepCacheMeta.from_dict(data)))
        return entries

    # -- writes -------------------------------------------------------------

    def _build_meta(
        self,
        step_id: str,
        step_hash: str,
        outputs: dict[str, dict[str, Any]],
        *,
        marker: bool = False,
        artifacts: list[str] | None = None,
        instance_index: int | None = None,
        instance_discriminator: dict[str, Any] | None = None,
        raw_inputs: dict[str, Any] | None = None,
    ) -> _StepCacheMeta:
        return _StepCacheMeta(
            step_id=step_id,
            step_hash=step_hash,
            outputs=outputs,
            marker=marker,
            run_id=self.run_id,
            created_at=datetime.now(timezone.utc).isoformat(),
            recipe=self._recipe_info,
            fingerprint_payload=self._payloads.get(step_id),
            provenance_ref=self.provenance_ref,
            artifacts=list(artifacts) if artifacts is not None else None,
            instance_index=instance_index,
            instance_discriminator=instance_discriminator,
            raw_inputs=raw_inputs,
        )

    def _write_meta(self, meta: _StepCacheMeta) -> None:
        entry_dir = self._entry_dir(meta.step_id, meta.step_hash)
        entry_dir.mkdir()
        (entry_dir / META_FILENAME).write_text(json.dumps(meta.to_dict(), indent=2))

    def write_alias(
        self, meta: _StepCacheMeta, step_hash: str, source: CheckpointManager
    ) -> bool:
        """Record an entry ``source`` holds under another hash at ``step_hash``.

        Writes only a sidecar, here, whose outputs are the absolute locations
        of the entry's artifacts, so the entry is found at ``step_hash`` from
        now on. Its artifacts list, raw inputs, provenance reference and
        instance fields are the entry's; ``earlier_hash`` names the entry. A
        marker gets a marker. Once the entry's artifacts are gone the alias is
        a miss, as any entry with missing artifacts is. A note at the entry's
        address in this root then names ``step_hash`` (:meth:`aliased_to`).

        Args:
            meta: The entry's sidecar, as ``source.read_meta`` returns it.
            step_hash: The hash to record it at, an instance hash for one
                instance of a fanned out step.
            source: The manager whose root holds the entry.

        Returns:
            False, writing nothing, when an artifact of the entry is missing.
        """
        outputs = {}
        for name, entry in meta.outputs.items():
            location = source._artifact_location(meta, entry["path"])
            if not location.exists():
                return False
            path = str(location)
            if location.is_local:
                path = Path(path).absolute().as_posix()
            outputs[name] = {**entry, "path": path}
        alias = self._build_meta(
            meta.step_id,
            step_hash,
            outputs,
            marker=meta.marker,
            artifacts=meta.artifacts,
            instance_index=meta.instance_index,
            instance_discriminator=meta.instance_discriminator,
            raw_inputs=meta.raw_inputs,
        )
        alias.provenance_ref = meta.provenance_ref
        alias.earlier_hash = meta.step_hash
        self._write_meta(alias)
        note = self._entry_dir(meta.step_id, meta.step_hash)
        note.mkdir()
        (note / ALIASED_FILENAME).write_text(json.dumps({"step_hash": step_hash}))
        return True

    def _note_only_dirs(self) -> list[StorageLocation]:
        """Entry folders under this root that hold nothing but an alias note.

        :meth:`write_alias` leaves its note at the address of the entry it
        records. When that entry is in another root, the note is all this
        root holds there, and no sidecar marks the folder as an entry.
        """
        return [
            note.parent
            for note in sorted(
                self.location.glob(f"*/*/{ALIASED_FILENAME}"), key=str
            )
            if [item.name for item in note.parent.listdir()] == [ALIASED_FILENAME]
        ]

    def aliased_to(self, step_id: str, step_hash: str) -> str | None:
        """The hash an alias in this root records the entry at ``step_hash`` at.

        None when no alias here was written for it.
        """
        loc = self._entry_dir(step_id, step_hash) / ALIASED_FILENAME
        try:
            return json.loads(loc.read_text()).get("step_hash")
        except (OSError, ValueError, AttributeError):
            return None

    def save_marker(
        self,
        step_id: str,
        *,
        artifacts: list[str] | None = None,
        raw_inputs: dict[str, Any] | None = None,
    ) -> None:
        """Record that a side-effect (sink / no-output) step ran for this hash.

        Writes a metadata-only sidecar (no serialized outputs) so a later run
        with an unchanged per-step hash can skip re-generating the step's
        on-disk side effects. ``artifacts`` records the user-facing files the
        step wrote (relative to the outputs dir) so a later run can verify they
        still exist before skipping.
        """
        step_hash = self._require_hash(step_id)
        self._write_meta(
            self._build_meta(
                step_id,
                step_hash,
                {},
                marker=True,
                artifacts=artifacts,
                raw_inputs=raw_inputs,
            )
        )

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
        """Persist a step's outputs, committing with a sidecar-last write.

        All artifacts land under ``<hash>/<run_id>/…`` first; the ``meta.json``
        sidecar is written last, making the entry visible atomically.
        ``artifacts`` records any user-facing files the step wrote (relative to
        the outputs dir), separate from the cached data ``outputs``.

        When ``instance_hash`` is given (Stage 8 map_over/sweep fan-out), the
        entry is addressed at that hash instead of the step's base hash, so each
        mapped/swept instance is its own content-addressed entry under
        ``<step_id>/<instance_hash[:8]>/``.

        ``write_token`` disambiguates the artifact subdirectory when two
        concurrent workers of the *same run* commit the same content hash
        (Stage 9): the artifacts land under ``<hash>/<run_id>.<token>/`` so the
        two writers never share an object key. The sidecar still commits last,
        so the loser is simply overwritten by an equivalent entry.
        """
        step_hash = instance_hash or self._require_hash(step_id)
        run_key = self.run_id if write_token is None else f"{self.run_id}.{write_token}"
        run_dir = self._entry_dir(step_id, step_hash) / run_key
        out_meta: dict[str, dict[str, Any]] = {}
        for out_name, value in outputs.items():
            category = _checkpoint_output_category(
                value, str(self.preferred_format)
            )
            category_loc = run_dir / category
            category_loc.mkdir()
            base = category_loc / _checkpoint_artifact_stem(out_name)
            target, fmt = _serialize_output(value, base, self.preferred_format)
            out_meta[out_name] = {
                "path": f"{run_key}/{category}/{target.name}",
                "format": fmt,
            }
            if value is None:
                out_meta[out_name]["null"] = True
        self._write_meta(
            self._build_meta(
                step_id,
                step_hash,
                out_meta,
                artifacts=artifacts,
                instance_index=instance_index,
                instance_discriminator=instance_discriminator,
                raw_inputs=raw_inputs,
            )
        )

    def clean(
        self,
        dag: PipelineDAG,
        mode: CleanMode = "intermediate",
        *,
        dry_run: bool = False,
        legacy_hashes: Mapping[str, str] | None = None,
    ) -> list[StorageLocation]:
        """Remove cache entries according to ``mode``; returns removed paths.

        The removal unit is a whole ``<hash>`` entry directory (sidecar +
        all run artifact dirs). Because a content-addressed root can hold
        entries from *many* recipes, per-recipe judgments only apply to
        entries whose ``step_id`` belongs to the given DAG.

        Modes:
            ``intermediate``: drop entries for this DAG's intermediate steps
                only, with those steps' empty instance index. Steps explicitly
                marked ``checkpoint: always`` in the recipe are protected and
                kept. Entries from other recipes are untouched.
            ``all``: drop every cache entry under the root, including legacy
                (v1, step_id-addressed) cache directories and folders that
                hold only an alias note, with the span index and the empty
                instance index. ``checkpoint: always`` marks are **not**
                protected.
            ``stale``: drop only entries for this DAG's steps whose hash does
                not match the current per-step hash. Entries whose step ids
                are unknown to this DAG are kept (they may belong to another
                recipe sharing the cache root). An entry at a step's
                ``legacy_hashes`` address, saved under the earlier pipeline
                input rule, still serves the step and is kept too, and so is
                an entry a kept alias points at (see :meth:`write_alias`). A
                folder of one of this DAG's steps that holds only an alias
                note is dropped once no kept alias points at it.
        """
        if not self.location.exists():
            return []
        _terminal, intermediate = classify_steps(dag)
        protected = explicit_checkpoint_steps(dag)
        legacy = dict(legacy_hashes or {})
        dag_step_ids = set(dag.nodes)
        removed: list[StorageLocation] = []
        stale: list[tuple[StorageLocation, _StepCacheMeta]] = []
        aliased: set[tuple[str, str]] = set()
        for meta_loc in self._iter_meta_paths():
            try:
                data = json.loads(meta_loc.read_text())
            except (OSError, json.JSONDecodeError):
                continue
            meta = _StepCacheMeta.from_dict(data)
            step_id = meta.step_id
            if mode == "intermediate":
                if step_id not in intermediate:
                    continue
                if step_id in protected:
                    continue
            if mode == "stale":
                if step_id not in dag_step_ids:
                    continue  # another recipe's entry — keep
                # Per-instance (map_over/sweep) entries are addressed by a
                # runtime-derived instance hash, not the step's base hash, so
                # they never match here; keep them rather than nuke valid
                # instance caches. Use ``all`` / ``intermediate`` to clear them.
                if meta.instance_index is not None:
                    if meta.earlier_hash is not None:
                        aliased.add((step_id, meta.earlier_hash))
                    continue
                current = (self._hashes.get(step_id), legacy.get(step_id))
                if meta.step_hash is not None and meta.step_hash in current:
                    if meta.earlier_hash is not None:
                        aliased.add((step_id, meta.earlier_hash))
                    continue
                stale.append((meta_loc, meta))
                continue

            removed.append(meta_loc.parent)  # the whole <step_id>/<hash> entry dir

        removed += [
            meta_loc.parent
            for meta_loc, meta in stale
            if (meta.step_id, meta.step_hash) not in aliased
        ]

        if mode != "intermediate":
            kept = {entry_dir_parts(*alias) for alias in aliased}
            step_dirs = {_sanitize_component(step_id) for step_id in dag_step_ids}
            for note_dir in self._note_only_dirs():
                address = (note_dir.parent.name, note_dir.name)
                if mode == "all" or (
                    address[0] in step_dirs and address not in kept
                ):
                    removed.append(note_dir)

        if mode == "intermediate":
            # Their instances recorded as empty go with their entries.
            for step_id in sorted(intermediate - protected):
                loc = self.location / _EMPTY_INDEX_DIR / _sanitize_component(step_id)
                if loc.exists():
                    removed.append(loc)

        if mode == "all":
            # Both indexes describe entries that are going too.
            for index_dir in (*_LEGACY_CACHE_DIRS, _SPAN_INDEX_DIR, _EMPTY_INDEX_DIR):
                loc = self.location / index_dir
                if loc.exists():
                    removed.append(loc)

        if dry_run:
            return removed
        # Remember the <step_id> parents so we can tidy up any that end up empty
        # (each entry dir is <step_id>/<hash>; removing the last hash of a step
        # would otherwise leave a stray empty step folder in a browsable cache).
        step_parents = {
            loc.parent
            for loc in removed
            if loc.name not in (*_LEGACY_CACHE_DIRS, _SPAN_INDEX_DIR, _EMPTY_INDEX_DIR)
        }
        for loc in removed:
            loc.rm()
        for parent in step_parents:
            if parent.is_local and parent.exists() and not any(parent.glob("*")):
                parent.rm()
        return removed

