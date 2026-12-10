# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""The instance time span index and the span precheck.

The shape of dive_analysis.yaml, in miniature:

    seg  -> sv     (mapped, checkpointed; one hour of pings per file)
    plan            (the window list, from outside the chain)
         -> window (mapped; the builtin select_ping_time_range, allow_empty)
         -> count  (mapped, checkpointed)
         -> total  (collect)

A run records each ``sv`` instance's first and last ping in the span index. A
later run with new windows uses it to report the files every window misses as
empty without probing, opening or windowing their ``sv``. Anything doubtful
must run exactly as it would without the index, and a span must never outlive
the checkpoint it describes.
"""

from __future__ import annotations

import collections
import json
import shutil
from pathlib import Path

import aa_si_utils.utils as si_utils
import fsspec
import numpy as np
import pandas as pd
import pytest
import xarray as xr

import _stage9_helpers as helpers
from aa_recipe_manager import api
from aa_recipe_manager.events import CallbackEventSink, MemoryEventSink, chain_lines
from aa_recipe_manager.executor.checkpoint import CheckpointManager
from aa_recipe_manager.executor.empties import EMPTY_INDEX_DIR
from aa_recipe_manager.executor.engine import runner, tasks
from aa_recipe_manager.executor.engine.tasks import precheck_inputs
from aa_recipe_manager.executor.spans import (
    SPAN_INDEX_DIR,
    dataset_coord_spans,
    drop_span_entries,
    drop_span_index,
    merge_span_index,
    read_span_index,
    span_index_location,
)
from aa_recipe_manager.executor.tiered import TieredCheckpointStore
from aa_recipe_manager.parallel import derive_instance_hash
from aa_recipe_manager.storage import StorageLocation

MOD = helpers.__name__
DEP = '{name: pytest, version: ">=7.0", source: pypi}'

#: Files 2 (all six pings) and 3 (three pings).
EARLY = [{"start": "2024-10-15T02:00:00", "end": "2024-10-15T03:00:20"}]
#: Files 4 (four pings) and 5 (six pings).
LATE = [{"start": "2024-10-15T04:00:15", "end": "2024-10-15T05:30:00"}]
#: Inside file 1's span, between two of its pings.
GAP = [{"start": "2024-10-15T01:00:01", "end": "2024-10-15T01:00:09"}]
#: What LATE counts once every file starts four hours later (see _shift_sv).
SHIFTED_LATE = [4, 6, None, None, None, None]


def _recipe(
    allow_empty: bool = True, fail_on: int | None = None, save_window: bool = False
) -> str:
    fail = "" if fail_on is None else f"\n      fail_on: {fail_on}"
    keep = "\n    checkpoint: always" if save_window else ""
    return f"""
recipe:
  name: span_index
  version: "1.0"
  description: windows over per-file Sv
  author: t
  schema_version: "1"
inputs:
  windows:
    type: list
steps:
  - id: seg
    op: custom
    custom_spec:
      description: files
      callable_path: {MOD}.hours
      outputs:
        items: {{type: list}}
      output_map: {{items: __return__}}
      dependency: {DEP}
  - id: plan
    op: custom
    checkpoint: always
    params:
      windows: ${{inputs.windows}}
    custom_spec:
      description: the window list
      callable_path: {MOD}.windows_of
      params:
        windows: {{type: list}}
      outputs:
        windows: {{type: list}}
      output_map: {{windows: __return__}}
      dependency: {DEP}
  - id: sv
    op: custom
    map_over: ${{seg.items}}
    checkpoint: always
    params:
      item: ${{_item}}
    custom_spec:
      description: per-file Sv
      callable_path: {MOD}.hourly_sv
      params:
        item: {{type: int}}
      outputs:
        ds_Sv: {{type: dataset}}
      output_map: {{ds_Sv: __return__}}
      dependency: {DEP}
  - id: window
    op: select_ping_time_range{keep}
    map_over: ${{seg.items}}
    inputs:
      ds_Sv: ${{sv.ds_Sv}}
    params:
      windows: ${{plan.windows}}
      allow_empty: {str(allow_empty).lower()}
  - id: count
    op: custom
    map_over: ${{seg.items}}
    checkpoint: always
    inputs:
      ds: ${{window.ds_Sv}}
    params:{fail or " {}"}
    custom_spec:
      description: pings in the window
      callable_path: {MOD}.ping_count
      inputs:
        ds: {{type: dataset}}
      params:
        fail_on: {{type: int, required: false}}
      outputs:
        n: {{type: int}}
      output_map: {{n: __return__}}
      dependency: {DEP}
  - id: total
    op: custom
    collect: ${{count.n}}
    inputs:
      values: ${{count.n}}
    custom_spec:
      description: fan in
      callable_path: {MOD}.sum_present
      inputs:
        values: {{type: int, many: true}}
      outputs:
        n: {{type: int}}
      output_map: {{n: __return__}}
      dependency: {DEP}
"""


def _run(tmp_path: Path, windows, text: str | None = None, **kwargs):
    recipe = tmp_path / "recipe.yaml"
    recipe.write_text(text or _recipe(), encoding="utf-8")
    options = dict(
        user_cache_dir=str(tmp_path / "cache"),
        outputs_dir=str(tmp_path / "out"),
        temp_dir=str(tmp_path / "tmp"),
    )
    options.update(kwargs)
    return api.execute(recipe, inputs={"windows": windows}, **options)


@pytest.fixture(autouse=True)
def counts(monkeypatch):
    """Calls of the window op and checkpoint loads, probes and saves, by name."""
    tally: collections.Counter = collections.Counter()
    helpers.SPAN_CALLS.clear()

    real_select = si_utils.select_ping_time_range

    def select(*args, **kwargs):
        tally["window"] += 1
        return real_select(*args, **kwargs)

    real_load = TieredCheckpointStore.load
    real_probe = CheckpointManager.has_checkpoint

    def load(self, step_id, **kwargs):
        tally[f"load {step_id}"] += 1
        return real_load(self, step_id, **kwargs)

    def probe(self, step_id, **kwargs):
        tally[f"probe {step_id}"] += 1
        return real_probe(self, step_id, **kwargs)

    real_save = TieredCheckpointStore.save

    def save(self, step_id, outputs, **kwargs):
        tally[f"save {step_id}"] += 1
        return real_save(self, step_id, outputs, **kwargs)

    monkeypatch.setattr(si_utils, "select_ping_time_range", select)
    monkeypatch.setattr(TieredCheckpointStore, "load", load)
    monkeypatch.setattr(TieredCheckpointStore, "save", save)
    monkeypatch.setattr(CheckpointManager, "has_checkpoint", probe)
    yield tally
    helpers.SPAN_CALLS.clear()


def _index_files(root: Path, step: str | None = None) -> list[Path]:
    files = sorted((root / SPAN_INDEX_DIR).rglob("*.json"))
    return [p for p in files if step is None or p.parent.name == step]


def _indexed(root: Path) -> dict:
    (path,) = _index_files(root, "sv")
    return json.loads(path.read_text())["spans"]


def _instance_metas(root: Path, step: str) -> dict[int, Path]:
    """The sidecar of each saved instance of a step, by instance index."""
    return {
        json.loads(path.read_text())["instance_index"]: path
        for path in (root / step).glob("*/meta.json")
    }


def _recorded_empty(root: Path, step: str) -> set[str]:
    """Instance hashes the empty instance index of a step holds, any hash."""
    found: set[str] = set()
    for path in (root / EMPTY_INDEX_DIR / step).glob("*.json"):
        found |= set(json.loads(path.read_text())["instances"])
    return found


def _save_empties_as_entries(monkeypatch) -> None:
    """Save an empty instance as an entry of nulls, as runs once did."""

    def keep(task, store, mid, inst_hash, out, artifact_paths):
        saved = tasks._save_member(task, store, mid, inst_hash, out, artifact_paths)
        return saved, False

    monkeypatch.setattr(tasks, "_keep_member", keep)


def _shift_sv(monkeypatch, hours: int) -> None:
    """Start every file's pings ``hours`` later, with no change to a hash."""
    real = helpers.hourly_sv
    monkeypatch.setattr(
        helpers, "hourly_sv", lambda item, pings=6: real(item + hours, pings)
    )


def _fail(*args, **kwargs):
    raise OSError("the span index is out of reach")


# ---------------------------------------------------------------------------
# Recording
# ---------------------------------------------------------------------------


def test_a_run_records_each_saved_instance_span(tmp_path):
    _run(tmp_path, EARLY)

    files = _index_files(tmp_path / "cache")
    assert {p.parent.name for p in files} == {"sv"}, "only Dataset outputs"
    entries = _indexed(tmp_path / "cache").values()
    spans = sorted(entry["ds_Sv"]["ping_time"] for entry in entries)
    assert len(spans) == 6
    assert spans[2] == ["2024-10-15T02:00:00", "2024-10-15T02:00:50"]


def test_spans_of_existing_checkpoints_are_learned_when_they_are_opened(tmp_path):
    """A cache built before the index gets one as runs read it."""
    _run(tmp_path, EARLY)
    for path in _index_files(tmp_path / "cache"):
        path.unlink()
    helpers.SPAN_CALLS.clear()

    _run(tmp_path, LATE)

    assert helpers.SPAN_CALLS.get("hourly_sv", 0) == 0
    assert len(_indexed(tmp_path / "cache")) == 6


# ---------------------------------------------------------------------------
# Using the index
# ---------------------------------------------------------------------------


def test_a_new_window_reads_only_the_files_it_touches(tmp_path, counts):
    _run(tmp_path, EARLY)
    counts.clear()
    helpers.SPAN_CALLS.clear()

    result = _run(tmp_path, LATE)

    assert counts["window"] == 2, "the op runs on files 4 and 5 only"
    assert counts["load sv"] == 2
    assert counts["probe sv"] == 1 + 2, "the planner's step probe, then files 4, 5"
    assert helpers.SPAN_CALLS.get("hourly_sv", 0) == 0
    assert result.outputs["total"]["n"] == 10
    assert result.outputs["count"]["n"] == [None, None, None, None, 4, 6]
    assert any("showed 4 of 6" in line for line in result.logs)


def _recipe_with_offset() -> str:
    """The recipe with a saved per-file ``offset`` that ``count`` takes as a param.

    As HB1603's dive_depth takes the transducer depth of the survey chain.
    """
    offset = f"""  - id: offset
    op: custom
    map_over: ${{seg.items}}
    checkpoint: always
    params:
      item: ${{_item}}
    custom_spec:
      description: a per-file value
      callable_path: {MOD}.file_offset
      params:
        item: {{type: int}}
      outputs:
        n: {{type: int}}
      output_map: {{n: __return__}}
      dependency: {DEP}
"""
    text = _recipe().replace("  - id: window\n", offset + "  - id: window\n")
    wired = text.replace(
        "    params: {}\n", "    params:\n      fail_on: ${offset.n}\n"
    )
    assert wired.count("id: offset") == 1 and "fail_on: ${offset.n}" in wired
    return wired


def test_a_file_the_window_misses_loads_nothing_its_later_steps_read(tmp_path, counts):
    """count is empty for such a file, so the offset it reads is not loaded."""
    text = _recipe_with_offset()
    _run(tmp_path, EARLY, text=text)
    counts.clear()

    result = _run(tmp_path, LATE, text=text)

    assert counts["load offset"] == 2, "files 4 and 5 only"
    assert counts["probe offset"] == counts["probe sv"] == 1 + 2
    assert result.outputs["count"]["n"] == [None, None, None, None, 4, 6]
    assert result.outputs["total"]["n"] == 10


def test_outputs_match_a_run_without_the_index(tmp_path):
    _run(tmp_path, EARLY)
    with_index = _run(tmp_path, LATE)
    (tmp_path / "plain").mkdir()
    _run(tmp_path / "plain", EARLY, use_span_index=False)
    without = _run(tmp_path / "plain", LATE, use_span_index=False)

    assert with_index.outputs["total"] == without.outputs["total"]
    assert with_index.outputs["count"]["n"] == without.outputs["count"]["n"]


def test_the_first_run_windows_every_file(tmp_path, counts):
    """There are no spans yet; this is the run that records them."""
    _run(tmp_path, EARLY)
    assert counts["window"] == 6


def test_the_second_run_skips_the_files_the_first_recorded(tmp_path, counts):
    _run(tmp_path, EARLY)
    assert len(_indexed(tmp_path / "cache")) == 6
    counts.clear()

    _run(tmp_path, LATE)

    assert counts["window"] == 2


def test_a_window_between_two_pings_still_runs_the_op(tmp_path, counts):
    _run(tmp_path, EARLY)
    counts.clear()

    result = _run(tmp_path, GAP)

    assert counts["window"] == 1, "file 1's span holds the window, so it runs"
    assert result.outputs["total"]["n"] == 0


def test_without_allow_empty_nothing_is_prefiltered(tmp_path, counts):
    everything = [{"start": "2024-10-15T00:00:00", "end": "2024-10-15T06:00:00"}]
    _run(tmp_path, EARLY)
    counts.clear()

    result = _run(tmp_path, everything, text=_recipe(allow_empty=False))

    assert counts["window"] == 6
    assert result.outputs["total"]["n"] == 36


@pytest.mark.parametrize(
    "options",
    [{"force": True}, {"force_steps": ["window"]}],
    ids=["force", "force_step"],
)
def test_a_forced_run_does_not_prefilter(tmp_path, counts, options):
    _run(tmp_path, EARLY)
    counts.clear()

    result = _run(tmp_path, LATE, **options)

    assert counts["window"] == 6
    assert result.outputs["total"]["n"] == 10


def test_a_run_only_does_not_prefilter(tmp_path, counts):
    _run(tmp_path, EARLY)
    _run(tmp_path, LATE, targets=["seg", "plan", "sv"])
    counts.clear()

    result = _run(tmp_path, LATE, targets=["window"], only=True)

    assert counts["window"] == 6
    assert sum(v is None for v in result.outputs["window"]["ds_Sv"]) == 4


def test_an_unreadable_index_falls_back_to_reading(tmp_path, counts):
    _run(tmp_path, EARLY)
    for path in _index_files(tmp_path / "cache"):
        path.write_text("not json")
    counts.clear()

    result = _run(tmp_path, LATE)

    assert counts["window"] == 6
    assert result.outputs["total"]["n"] == 10


def test_a_missing_precheck_falls_back_to_reading(tmp_path, counts, monkeypatch):
    """An older aa_si_utils without the precheck runs as it always did."""
    _run(tmp_path, EARLY)
    monkeypatch.delattr(si_utils, "ping_time_selection_is_empty")
    counts.clear()

    result = _run(tmp_path, LATE)

    assert counts["window"] == 6
    assert result.outputs["total"]["n"] == 10
    assert any("is unavailable" in line for line in result.logs)


def test_a_failed_run_keeps_the_spans_it_learned(tmp_path):
    with pytest.raises(Exception, match="failing on file 2"):
        _run(tmp_path, EARLY, text=_recipe(fail_on=2))

    assert len(_indexed(tmp_path / "cache")) >= 1


def test_the_option_off_records_and_never_prefilters(tmp_path, counts):
    _run(tmp_path, EARLY, use_span_index=False)
    assert len(_indexed(tmp_path / "cache")) == 6
    counts.clear()

    result = _run(tmp_path, LATE, use_span_index=False)

    assert counts["window"] == 6
    assert result.outputs["total"]["n"] == 10


def test_a_step_with_no_dataset_output_gets_no_index_file(tmp_path):
    """count saves every instance, twice over, and none has a span."""
    _run(tmp_path, EARLY)
    _run(tmp_path, EARLY, force=True)

    files = _index_files(tmp_path / "cache")
    assert [p.parent.name for p in files] == ["sv"]


# ---------------------------------------------------------------------------
# A span never outlives its checkpoint
# ---------------------------------------------------------------------------


def test_a_forced_save_with_the_option_off_is_still_recorded(
    tmp_path, counts, monkeypatch
):
    """Otherwise the index goes on describing the pings the files held before."""
    _run(tmp_path, EARLY)
    _shift_sv(monkeypatch, 4)
    _run(tmp_path, EARLY, force_steps=["sv"], use_span_index=False)
    counts.clear()

    result = _run(tmp_path, LATE)

    assert result.outputs["count"]["n"] == SHIFTED_LATE
    assert counts["window"] == 2


def test_a_forced_save_whose_index_write_fails_leaves_no_span(
    tmp_path, counts, monkeypatch
):
    _run(tmp_path, EARLY)
    _shift_sv(monkeypatch, 4)
    with monkeypatch.context() as patch:
        patch.setattr(runner, "merge_span_index", _fail)
        forced = _run(tmp_path, EARLY, force_steps=["sv"])
    assert any("was not written" in line for line in forced.logs)
    assert not _index_files(tmp_path / "cache")
    counts.clear()

    result = _run(tmp_path, LATE)
    (tmp_path / "plain").mkdir()
    without = _run(tmp_path / "plain", LATE, use_span_index=False)

    assert counts["window"] == 6 + 6, "every file is opened, in both runs"
    assert result.outputs["count"]["n"] == SHIFTED_LATE
    assert result.outputs["count"]["n"] == without.outputs["count"]["n"]


def test_a_forced_run_stops_when_the_index_cannot_be_deleted(tmp_path, monkeypatch):
    _run(tmp_path, EARLY)
    metas = _instance_metas(tmp_path / "cache", "sv").values()
    saved = {path: path.read_text() for path in metas}
    index = _indexed(tmp_path / "cache")
    helpers.SPAN_CALLS.clear()
    monkeypatch.setattr(runner, "drop_span_entries", _fail)

    with pytest.raises(Exception, match="span index of 'sv' could not be updated"):
        _run(tmp_path, EARLY, force_steps=["sv"])

    assert helpers.SPAN_CALLS.get("hourly_sv", 0) == 0
    assert {path: path.read_text() for path in saved} == saved
    assert _indexed(tmp_path / "cache") == index


def test_a_forced_run_keeps_the_spans_of_other_files(tmp_path):
    """As for a survey step whose other files this run's query does not name."""
    cache = tmp_path / "cache"
    _run(tmp_path, EARLY)
    (path,) = _index_files(cache, "sv")
    data = json.loads(path.read_text())
    other = {"ds_Sv": {"ping_time": ["2016-08-14T00:00:00", "2016-08-14T01:00:00"]}}
    data["spans"]["another file"] = other
    path.write_text(json.dumps(data))
    before = _indexed(cache)

    _run(tmp_path, EARLY, force_steps=["sv"])

    after = _indexed(cache)
    assert after["another file"] == other
    assert after == before


def test_a_save_with_no_span_clears_the_one_recorded_before(
    tmp_path, counts, monkeypatch
):
    """File 0 is lost and comes back with no pings, so nothing can be said of it."""
    cache = tmp_path / "cache"
    _run(tmp_path, EARLY)
    shutil.rmtree(_instance_metas(cache, "sv")[0].parent)
    real = helpers.hourly_sv
    monkeypatch.setattr(helpers, "hourly_sv", lambda item, pings=6: real(item, 0))
    _run(tmp_path, EARLY, targets=["sv"])
    assert sorted(len(entry) for entry in _indexed(cache).values()) == [0] + [1] * 5
    counts.clear()

    result = _run(tmp_path, LATE)

    assert counts["window"] == 3, "files 4 and 5, and file 0 for want of a span"
    assert result.outputs["count"]["n"] == [None, None, None, None, 4, 6]


# ---------------------------------------------------------------------------
# A saved window
# ---------------------------------------------------------------------------


def test_a_saved_empty_window_is_not_saved_again(tmp_path, counts):
    """A later param changes, so count runs again and needs every window."""
    _run(tmp_path, EARLY, text=_recipe(save_window=True))
    counts.clear()

    result = _run(tmp_path, EARLY, text=_recipe(save_window=True, fail_on=99))

    assert counts["save window"] == 0
    assert counts["save count"] == 2, "files 2 and 3; the others are recorded"
    assert result.outputs["total"]["n"] == 9


def test_an_empty_window_whose_sidecar_does_not_say_so_is_saved_once(
    tmp_path, counts, monkeypatch
):
    """As for an entry saved before sidecars recorded which outputs are None."""
    with monkeypatch.context() as patch:
        _save_empties_as_entries(patch)
        _run(tmp_path, EARLY, text=_recipe(save_window=True))
    for path in _instance_metas(tmp_path / "cache", "window").values():
        meta = json.loads(path.read_text())
        meta["outputs"]["ds_Sv"].pop("null", None)
        path.write_text(json.dumps(meta))
    counts.clear()

    _run(tmp_path, EARLY, text=_recipe(save_window=True, fail_on=98))
    assert counts["save window"] == 4, "files 0, 1, 4 and 5"
    counts.clear()

    _run(tmp_path, EARLY, text=_recipe(save_window=True, fail_on=99))
    assert counts["save window"] == 0


def test_a_window_a_forced_run_saved_empty_stays_empty(tmp_path, counts, monkeypatch):
    text = _recipe(save_window=True)
    _run(tmp_path, EARLY, text=text)
    _shift_sv(monkeypatch, 4)
    _run(tmp_path, EARLY, text=text, force_steps=["sv"])
    counts.clear()

    result = _run(tmp_path, EARLY, text=_recipe(save_window=True, fail_on=99))

    assert counts["save window"] == 0
    assert result.outputs["count"]["n"] == [None] * 6


def test_a_saved_window_with_pings_is_replaced_when_prefiltered(tmp_path, counts):
    """The index is edited to put every file outside the window."""
    cache = tmp_path / "cache"
    _run(tmp_path, EARLY, text=_recipe(save_window=True))
    (path,) = _index_files(cache, "sv")
    data = json.loads(path.read_text())
    for entry in data["spans"].values():
        entry["ds_Sv"]["ping_time"] = ["2024-10-16T00:00:00", "2024-10-16T00:00:50"]
    path.write_text(json.dumps(data))
    counts.clear()

    result = _run(tmp_path, EARLY, text=_recipe(save_window=True, fail_on=99))

    assert counts["save window"] == 2, "files 2 and 3 held pings"
    assert result.outputs["count"]["n"] == [None] * 6
    held = _instance_metas(cache, "window").values()
    assert all(json.loads(p.read_text())["outputs"]["ds_Sv"]["null"] for p in held)


# ---------------------------------------------------------------------------
# The empty instance index
# ---------------------------------------------------------------------------


def test_an_empty_instance_is_recorded_and_not_saved(tmp_path, counts):
    cache = tmp_path / "cache"

    result = _run(tmp_path, EARLY)

    assert counts["save count"] == 2, "files 2 and 3"
    assert len(_instance_metas(cache, "count")) == 2
    assert len(_recorded_empty(cache, "count")) == 4
    (path,) = (cache / EMPTY_INDEX_DIR / "count").glob("*.json")
    assert json.loads(path.read_text())["outputs"] == ["n"]
    assert result.outputs["count"]["n"] == [None, None, 6, 3, None, None]


def test_a_rerun_takes_recorded_instances_without_reading_the_cache(tmp_path, counts):
    first = _run(tmp_path, EARLY)
    counts.clear()
    helpers.SPAN_CALLS.clear()

    result = _run(tmp_path, EARLY)

    assert counts["window"] == 0
    assert counts["save count"] == 0
    assert counts["probe count"] == 1 + 2, "the planner's, then files 2 and 3"
    assert counts["load sv"] == 0
    assert helpers.SPAN_CALLS.get("ping_count", 0) == 0
    assert result.outputs["count"]["n"] == first.outputs["count"]["n"]
    assert result.outputs["total"] == first.outputs["total"]
    assert any("mapped count: 6 instance(s) (0 computed, 6 cached" in line
               for line in result.logs)


def test_recorded_instances_serve_a_run_without_the_span_index(tmp_path, counts):
    """The first run windows every file; the index then stands in for it."""
    _run(tmp_path, EARLY, use_span_index=False)
    assert counts["window"] == 6
    assert len(_recorded_empty(tmp_path / "cache", "count")) == 4
    counts.clear()

    result = _run(tmp_path, EARLY, use_span_index=False)

    assert counts["window"] == 0
    assert counts["load sv"] == 0
    assert result.outputs["count"]["n"] == [None, None, 6, 3, None, None]


def test_a_run_only_takes_recorded_instances_as_cached(tmp_path, counts):
    """Without them the empty files would need window, which is not saved."""
    _run(tmp_path, EARLY)
    _run(tmp_path, EARLY, targets=["seg", "plan", "sv"])
    counts.clear()

    result = _run(tmp_path, EARLY, targets=["count"], only=True)

    assert counts["window"] == 0
    assert result.outputs["count"]["n"] == [None, None, 6, 3, None, None]


def test_entries_of_nulls_saved_before_the_index_still_serve(
    tmp_path, counts, monkeypatch
):
    cache = tmp_path / "cache"
    with monkeypatch.context() as patch:
        _save_empties_as_entries(patch)
        _run(tmp_path, EARLY)
    assert len(_instance_metas(cache, "count")) == 6
    assert not _recorded_empty(cache, "count")
    counts.clear()

    result = _run(tmp_path, EARLY)

    assert counts["window"] == 0 and counts["save count"] == 0
    assert not _recorded_empty(cache, "count"), "a listed address is not recorded"
    assert result.outputs["count"]["n"] == [None, None, 6, 3, None, None]


@pytest.mark.parametrize("limit", [32, 2])
def test_the_preview_and_artifacts_count_recorded_instances_as_held(tmp_path, limit):
    """Probed one by one under the limit, matched against a listing over it."""
    _run(tmp_path, EARLY)
    _run(tmp_path, EARLY, targets=["seg", "plan", "sv"])
    options = dict(
        inputs={"windows": EARLY},
        user_cache_dir=str(tmp_path / "cache"),
        instance_probe_limit=limit,
    )

    count = api.plan_preview(tmp_path / "recipe.yaml", **options).step("count")
    found = api.step_artifacts(tmp_path / "recipe.yaml", "count", **options)

    assert count.held_by == ["user"] and count.instances_held == {"user": 6}
    assert count.planned == "load-user"
    assert (found.held_by, found.instances, found.found, found.empty) == (
        ["user"], 6, 6, 4,
    )
    assert [record.instance_index for record in found.artifacts] == [2, 3]
    assert "6 of 6 instances found  4 empty" in found.format_text()


def _preview(tmp_path, windows):
    return api.plan_preview(
        tmp_path / "recipe.yaml",
        inputs={"windows": windows},
        user_cache_dir=str(tmp_path / "cache"),
    )


def test_the_preview_counts_the_files_a_new_window_misses_as_empty(tmp_path):
    _run(tmp_path, EARLY)
    _run(tmp_path, LATE, targets=["seg", "plan"])

    preview = _preview(tmp_path, LATE)

    sv, window, count = (preview.step(s) for s in ("sv", "window", "count"))
    assert (sv.instances_empty, sv.instances_held_data) == (0, {"user": 6})
    assert window.instances_empty == 4, "files 0 to 3 lie outside LATE"
    assert (count.instances_empty, count.instances_held_data) == (4, {"user": 0})
    assert count.held_by == [] and count.planned == "compute"


def test_the_preview_counts_recorded_empties_against_files_with_data(tmp_path):
    _run(tmp_path, EARLY)
    _run(tmp_path, EARLY, targets=["seg", "plan", "sv"])

    count = _preview(tmp_path, EARLY).step("count")

    assert count.held_by == ["user"] and count.instances_held == {"user": 6}
    assert (count.instances_empty, count.instances_held_data) == (4, {"user": 2})


def test_the_preview_without_a_span_index_knows_no_empties(tmp_path):
    _run(tmp_path, EARLY)
    _run(tmp_path, LATE, targets=["seg", "plan"])
    shutil.rmtree(tmp_path / "cache" / SPAN_INDEX_DIR)

    preview = _preview(tmp_path, LATE)

    for step in ("window", "count"):
        assert preview.step(step).instances_empty == 0
    assert preview.step("count").instances_held_data == {"user": 0}


def test_a_failed_run_keeps_the_instances_it_recorded(tmp_path):
    with pytest.raises(Exception, match="failing on file 2"):
        _run(tmp_path, EARLY, text=_recipe(fail_on=2))

    assert len(_recorded_empty(tmp_path / "cache", "count")) >= 2, "files 0 and 1"


def test_a_forced_run_replaces_what_the_index_held(tmp_path, monkeypatch):
    """Every file moves two hours on, so files 4 and 5 now hold the pings."""
    cache = tmp_path / "cache"
    _run(tmp_path, EARLY)
    before = _recorded_empty(cache, "count")
    _shift_sv(monkeypatch, -2)

    result = _run(tmp_path, EARLY, force=True)

    assert result.outputs["count"]["n"] == [None, None, None, None, 6, 3]
    after = _recorded_empty(cache, "count")
    assert len(after) == 2 and after < before, "files 0 and 1 stay recorded"
    metas = _instance_metas(cache, "count")
    assert sorted(metas) == [2, 3, 4, 5]
    outputs = {i: json.loads(p.read_text())["outputs"]["n"] for i, p in metas.items()}
    nulls = {i: output.get("null") for i, output in outputs.items()}
    assert nulls == {2: True, 3: True, 4: None, 5: None}


@pytest.mark.parametrize("list_cached", [False, True])
def test_an_earlier_rule_entry_does_not_replace_a_forced_empty_result(
    tmp_path, monkeypatch, list_cached
):
    """Files 2 and 3 hold values at their earlier address and are now empty.

    Aliases are written as the chain opens, or before the run when the file
    list is cached.
    """
    cache = tmp_path / "cache"
    _run(tmp_path, EARLY)
    if list_cached:
        _run(tmp_path, EARLY, targets=["seg"])
    hashes = api.step_hashes(tmp_path / "recipe.yaml", inputs={"windows": EARLY})
    for path in _instance_metas(cache, "count").values():
        meta = json.loads(path.read_text())
        meta["step_hash"] = derive_instance_hash(
            hashes["count"].legacy_hash, meta["instance_discriminator"]
        )
        path.write_text(json.dumps(meta))
        shutil.copytree(path.parent, cache / "count" / meta["step_hash"][:8])
        shutil.rmtree(path.parent)
    _shift_sv(monkeypatch, -2)
    expected = [None, None, None, None, 6, 3]

    assert _run(tmp_path, EARLY, force=True).outputs["count"]["n"] == expected
    assert _run(tmp_path, EARLY).outputs["count"]["n"] == expected


def _recipe_with_trim() -> str:
    """The recipe with a saved per-file step, ``trim``, between window and count."""
    trim = """  - id: trim
    op: select_ping_time_range
    map_over: ${seg.items}
    checkpoint: always
    inputs:
      ds_Sv: ${window.ds_Sv}
    params:
      start: "2024-10-15T00:00:00"
      allow_empty: true
"""
    text = _recipe().replace("  - id: count\n", trim + "  - id: count\n")
    return text.replace("ds: ${window.ds_Sv}", "ds: ${trim.ds_Sv}")


def test_a_saved_step_inside_the_chain_is_held_for_every_file(tmp_path):
    """The empty files of trim are recorded though only empty steps read them."""
    text = _recipe_with_trim()
    _run(tmp_path, LATE, text=text)
    _run(tmp_path, EARLY, text=text, targets=["seg"])

    result = _run(tmp_path, EARLY, text=text)

    assert any("showed 4 of 6" in line for line in result.logs)
    preview = api.plan_preview(
        tmp_path / "recipe.yaml",
        inputs={"windows": EARLY},
        user_cache_dir=str(tmp_path / "cache"),
    )
    assert preview.step("trim").held_by == ["user"]
    assert result.outputs["total"]["n"] == 9


def test_a_cached_rerun_does_not_read_old_entries_of_nulls(tmp_path, monkeypatch):
    """count is a hit for every file, so nothing asks what window holds."""
    text = _recipe(save_window=True)
    with monkeypatch.context() as patch:
        _save_empties_as_entries(patch)
        _run(tmp_path, EARLY, text=text)
    monkeypatch.setattr(TieredCheckpointStore, "saved_as_none", _fail)

    result = _run(tmp_path, EARLY, text=text)

    assert any("mapped window: 6 instance(s) (0 computed" in line
               for line in result.logs)
    assert result.outputs["total"]["n"] == 9


def test_a_forced_run_stops_when_the_empty_index_cannot_be_changed(
    tmp_path, monkeypatch
):
    cache = tmp_path / "cache"
    _run(tmp_path, EARLY)
    before = _recorded_empty(cache, "count")
    helpers.SPAN_CALLS.clear()
    monkeypatch.setattr(runner, "drop_empty_entries", _fail)

    with pytest.raises(Exception, match="empty instance index of 'count'"):
        _run(tmp_path, EARLY, force_steps=["count"])

    assert helpers.SPAN_CALLS.get("ping_count", 0) == 0
    assert _recorded_empty(cache, "count") == before


def test_an_index_that_cannot_be_written_does_not_fail_the_run(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "merge_empty_index", _fail)

    result = _run(tmp_path, EARLY)

    assert result.outputs["total"]["n"] == 9
    assert any("empty instance index for count was not written" in line
               for line in result.logs)
    assert not _recorded_empty(tmp_path / "cache", "count")


def test_the_dask_executor_records_and_reads_the_empty_index(tmp_path, counts):
    pytest.importorskip("distributed")
    options = dict(executor="dask", executor_options={"n_workers": 2})
    first = _run(tmp_path, EARLY, **options)
    assert len(_recorded_empty(tmp_path / "cache", "count")) == 4
    helpers.SPAN_CALLS.clear()

    result = _run(tmp_path, EARLY, **options)

    assert result.outputs["count"]["n"] == first.outputs["count"]["n"]
    assert result.outputs["total"]["n"] == 9


# ---------------------------------------------------------------------------
# Tiers
# ---------------------------------------------------------------------------

SURVEY_ROOT = "memory://span/survey"
USER_ROOT = "memory://span/user"
CURATOR_ROOT = "memory://span/curator"


@pytest.fixture
def memory_fs():
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    fs.pseudo_dirs[:] = [""]
    yield fs
    fs.store.clear()
    fs.pseudo_dirs[:] = [""]


def _snapshot(fs, prefix: str) -> dict[str, bytes]:
    return {path: fs.cat_file(path) for path in sorted(fs.find(prefix))}


def _tier_index(fs, tier: str) -> list[str]:
    return [p for p in fs.find(f"span/{tier}") if SPAN_INDEX_DIR in p]


def _curated_run(tmp_path, windows):
    return _run(
        tmp_path, windows,
        user_cache_dir=CURATOR_ROOT,
        survey_cache_dir=SURVEY_ROOT,
        cache_write_tier="survey",
    )


def test_a_user_run_never_writes_the_survey_tier(tmp_path, counts, memory_fs):
    _curated_run(tmp_path, EARLY)
    survey_index = _tier_index(memory_fs, "survey")
    assert len(survey_index) == 1, "a curated run publishes the index"
    before = _snapshot(memory_fs, "span/survey")
    counts.clear()

    result = _run(
        tmp_path, LATE, user_cache_dir=USER_ROOT, survey_cache_dir=SURVEY_ROOT
    )

    assert _snapshot(memory_fs, "span/survey") == before
    assert counts["window"] == 2, "the survey tier's index is used"
    assert result.outputs["total"]["n"] == 10


def test_a_user_run_records_no_spans_for_survey_checkpoints(tmp_path, memory_fs):
    """Files 4 and 5 are loaded from the survey tier, whose index has them."""
    _curated_run(tmp_path, EARLY)

    _run(tmp_path, LATE, user_cache_dir=USER_ROOT, survey_cache_dir=SURVEY_ROOT)

    assert not _tier_index(memory_fs, "user")


def test_a_user_checkpoint_does_not_take_a_survey_span(
    tmp_path, counts, memory_fs, monkeypatch
):
    """The user tier holds other pings than the survey tier, and no spans."""
    tiers = dict(user_cache_dir=USER_ROOT, survey_cache_dir=SURVEY_ROOT)
    with monkeypatch.context() as patch:
        _shift_sv(patch, 4)
        _run(tmp_path, EARLY, **tiers)
    for path in _tier_index(memory_fs, "user"):
        memory_fs.rm(path)
    _curated_run(tmp_path, EARLY)
    counts.clear()

    result = _run(tmp_path, LATE, **tiers)

    assert counts["window"] == 6
    assert result.outputs["count"]["n"] == SHIFTED_LATE


# ---------------------------------------------------------------------------
# Dask
# ---------------------------------------------------------------------------


def test_the_dask_executor_gives_the_same_result(tmp_path):
    pytest.importorskip("distributed")
    options = dict(executor="dask", executor_options={"n_workers": 2})
    _run(tmp_path, EARLY, **options)

    result = _run(tmp_path, LATE, **options)

    assert result.outputs["total"]["n"] == 10
    assert result.outputs["count"]["n"] == [None, None, None, None, 4, 6]
    assert any("showed 4 of 6" in line for line in result.logs)


def test_a_forced_save_under_dask_is_recorded(tmp_path, monkeypatch):
    pytest.importorskip("distributed")
    options = dict(executor="dask", executor_options={"n_workers": 2})
    _run(tmp_path, EARLY, **options)
    _shift_sv(monkeypatch, 4)
    _run(tmp_path, EARLY, force_steps=["sv"], **options)

    result = _run(tmp_path, LATE, **options)

    assert result.outputs["count"]["n"] == SHIFTED_LATE
    assert any("showed 4 of 6" in line for line in result.logs)


# ---------------------------------------------------------------------------
# Units
# ---------------------------------------------------------------------------


def test_dataset_coord_spans_takes_increasing_time_dimensions_only():
    times = pd.date_range("2024-10-15", periods=3, freq="10s")
    ds = xr.Dataset(
        {"Sv": (("ping_time", "range"), np.zeros((3, 2)))},
        coords={"ping_time": times, "range": [1.0, 2.0]},
    )
    reversed_ds = ds.isel(ping_time=[2, 1, 0])
    empty = ds.isel(ping_time=slice(0, 0))

    assert dataset_coord_spans({"ds": ds, "n": 3}) == {
        "ds": {"ping_time": ["2024-10-15T00:00:00", "2024-10-15T00:00:20"]}
    }
    assert dataset_coord_spans({"ds": reversed_ds}) is None
    assert dataset_coord_spans({"ds": empty}) is None
    assert dataset_coord_spans({"ds": None}) is None
    assert dataset_coord_spans({"ds": ds["Sv"]}) is None, "a DataArray"


def test_the_index_merges_and_ignores_another_hash(tmp_path):
    root = StorageLocation.parse(str(tmp_path))
    span = {"ds": {"ping_time": ["a", "b"]}}

    assert merge_span_index(root, "sv", "h1", {"i1": span}) == 1
    assert merge_span_index(root, "sv", "h1", {"i1": span}) == 0
    assert merge_span_index(root, "sv", "h1", {"i2": span}) == 1
    assert merge_span_index(root, "sv", "h1", {"i3": None}) == 0

    assert set(read_span_index(root, "sv", "h1")) == {"i1", "i2"}
    assert merge_span_index(root, "sv", "h1", {"i2": None}) == 1
    assert merge_span_index(root, "sv", "h1", {"i2": None}) == 0
    assert read_span_index(root, "sv", "h1") == {"i1": span, "i2": {}}
    location = span_index_location(root, "sv", "h1")
    data = json.loads(Path(location.url).read_text())
    data["step_hash"] = "other"
    Path(location.url).write_text(json.dumps(data))
    assert read_span_index(root, "sv", "h1") == {}


def test_dropping_the_index_removes_one_hash_and_tolerates_none(tmp_path):
    root = StorageLocation.parse(str(tmp_path))
    span = {"ds": {"ping_time": ["a", "b"]}}
    merge_span_index(root, "sv", "h1", {"i1": span})
    merge_span_index(root, "sv", "other", {"i1": span})

    drop_span_index(root, "sv", "h1")
    drop_span_index(root, "sv", "h1")

    assert read_span_index(root, "sv", "h1") == {}
    assert read_span_index(root, "sv", "other") == {"i1": span}


def test_dropping_entries_keeps_the_others(tmp_path):
    root = StorageLocation.parse(str(tmp_path))
    span = {"ds": {"ping_time": ["a", "b"]}}
    merge_span_index(root, "sv", "h1", {"i1": span, "i2": span, "i3": span})

    assert drop_span_entries(root, "sv", "h1", {"i1", "i2", "absent"}) == 2
    assert read_span_index(root, "sv", "h1") == {"i3": span}
    assert drop_span_entries(root, "sv", "h1", {"absent"}) == 0


def test_dropping_every_entry_deletes_the_file(tmp_path):
    root = StorageLocation.parse(str(tmp_path))
    merge_span_index(root, "sv", "h1", {"i1": {"ds": {"t": ["a", "b"]}}})

    assert drop_span_entries(root, "sv", "h1", {"i1"}) == 1
    assert not Path(span_index_location(root, "sv", "h1").url).exists()
    assert drop_span_entries(root, "sv", "h1", {"i1"}) == 0


def test_dropping_entries_from_an_unreadable_file_raises(tmp_path):
    root = StorageLocation.parse(str(tmp_path))
    Path(span_index_location(root, "sv", "h1").url).mkdir(parents=True)

    with pytest.raises(OSError):
        drop_span_entries(root, "sv", "h1", {"i1"})


def test_an_in_chain_param_disqualifies_the_precheck(tmp_path):
    text = _recipe().replace(
        "      windows: ${plan.windows}\n",
        "      windows: ${plan.windows}\n      dim: ${sv.ds_Sv}\n",
    )
    recipe = tmp_path / "recipe.yaml"
    recipe.write_text(text, encoding="utf-8")
    dag = api.load(recipe)
    members = [s for s in dag.topological_order if dag.nodes[s].step.map_over]

    assert "window" in precheck_inputs(members, api.load(_write(tmp_path)))
    assert "window" not in precheck_inputs(members, dag)


def _write(tmp_path: Path) -> Path:
    path = tmp_path / "plain.yaml"
    path.write_text(_recipe(), encoding="utf-8")
    return path


def test_the_precheck_is_not_part_of_the_step_hash(tmp_path):
    from aa_recipe_manager.executor.checkpoint import compute_step_fingerprints

    dag = api.load(_write(tmp_path))
    impl = dag.nodes["window"].implementation
    assert impl.span_precheck is not None

    with_check = compute_step_fingerprints(dag, {"windows": EARLY}).hashes
    dag.nodes["window"].implementation = impl.model_copy(
        update={"span_precheck": None}
    )
    without = compute_step_fingerprints(dag, {"windows": EARLY}).hashes

    assert with_check == without


def test_the_builtin_precheck_names_a_real_port_and_function():
    from aa_recipe_manager.executor.invocation import import_callable
    from aa_recipe_manager.registry.loader import load_builtin_registry

    registry = load_builtin_registry()
    spec = registry.get_spec("select_ping_time_range")
    impl = registry.get_implementation("select_ping_time_range")
    assert impl.span_precheck.input in spec.inputs
    assert callable(import_callable(impl.span_precheck.callable_path))


def test_clean_all_removes_the_index(tmp_path):
    _run(tmp_path, EARLY)
    assert _index_files(tmp_path / "cache")

    assert _recorded_empty(tmp_path / "cache", "count")

    api.clean(_write(tmp_path), user_cache_dir=str(tmp_path / "cache"), mode="all")

    assert not (tmp_path / "cache" / SPAN_INDEX_DIR).exists()
    assert not (tmp_path / "cache" / EMPTY_INDEX_DIR).exists()


def test_clean_intermediate_removes_the_empty_index_of_the_steps_it_clears(tmp_path):
    """count is saved by the eager mode here, so nothing protects it."""
    cache = tmp_path / "cache"
    text = _recipe().replace(
        "    checkpoint: always\n    inputs:\n      ds: ${window.ds_Sv}",
        "    inputs:\n      ds: ${window.ds_Sv}",
    )
    assert text != _recipe()
    _run(tmp_path, EARLY, text=text, checkpoint_mode="eager")
    assert _recorded_empty(cache, "count")
    recipe = tmp_path / "recipe.yaml"

    api.clean(recipe, user_cache_dir=str(cache), mode="stale")
    assert _recorded_empty(cache, "count"), "kept, as instance entries are"

    api.clean(recipe, user_cache_dir=str(cache), mode="intermediate")
    assert not (cache / EMPTY_INDEX_DIR / "count").exists()


@pytest.mark.parametrize(
    "flag, windowed", [("--span-index", 2), ("--no-span-index", 6)]
)
def test_the_cli_flag(tmp_path, cli_runner, counts, flag, windowed):
    from aa_recipe_manager.cli import main

    recipe = _write(tmp_path)
    config = tmp_path / "run.config.yaml"
    for windows in (EARLY, LATE):
        counts.clear()
        config.write_text("inputs:\n  windows: " + json.dumps(windows) + "\n")
        result = cli_runner.invoke(
            main,
            [
                "run", str(recipe), "--config", str(config),
                "--user-cache-dir", str(tmp_path / "cache"),
                "--outputs-dir", str(tmp_path / "out"),
                "--temp-dir", str(tmp_path / "tmp"),
                flag,
            ],
        )
        assert result.exit_code == 0, result.output
    assert len(_indexed(tmp_path / "cache")) == 6, "recorded either way"
    assert counts["window"] == windowed


# ---------------------------------------------------------------------------
# What the run says about the window
# ---------------------------------------------------------------------------


def _watched(tmp_path, windows, **kwargs):
    """Run, returning the chain's forecast, its finished instances and the sink."""
    sink = MemoryEventSink()
    _run(tmp_path, windows, events=sink, **kwargs)
    (started,) = sink.of("chain_started")
    return started.data, [e.data for e in sink.of("instance_finished")], sink


def test_the_forecast_knows_what_the_window_leaves(tmp_path, capsys):
    _run(tmp_path, EARLY)
    capsys.readouterr()

    started, done, sink = _watched(tmp_path, LATE)

    assert started["narrowed_by"] == {"step": "window", "empty": 4, "unchecked": 0}
    assert started["work"] == 2
    assert started["members"]["sv"] == {
        "compute": 0, "cached": 2, "empty": 0, "skipped": 4, "tier": "user",
    }
    assert chain_lines(started) == [
        "window: 2 of 6 items have data in the window; 4 skipped",
        "sv: cached in user, 2 of 2 items",
        "window, count: 2 items to compute",
    ]
    assert [d["work"] for d in done] == [False] * 4 + [True] * 2
    assert [d["progress"]["work_done"] for d in done] == [0, 0, 0, 0, 1, 2]
    assert {d["progress"]["work"] for d in done} == {2}
    assert [d["progress"]["eta_seconds"] for d in done[:4]] == [None] * 4
    assert done[-1]["progress"]["with_data"] == 2
    assert done[0]["empty"] == ["count"], "window has no reader left, so it is skipped"
    ends = {e.data["step"]: e.data for e in sink.of("step_finished")}
    assert ends["count"]["instances"] == {
        "count": 6, "computed": 6, "cached": 0, "skipped": 0,
        "empty_computed": 4, "empty_cached": 0,
    }
    assert [ends[s]["summarized"] for s in ("sv", "window", "count")] == [
        True, False, False,
    ]
    assert "span index showed" not in capsys.readouterr().out, "said by the summary"


@pytest.mark.parametrize(
    "options",
    [{"use_span_index": False}, {"force": True}, {"force_steps": ["window"]},
     {"no_checkpoints": True}],
    ids=["no_index", "force", "force_step", "no_store"],
)
def test_a_window_that_must_check_every_file_says_so(tmp_path, options):
    _run(tmp_path, EARLY)

    started, done, _ = _watched(tmp_path, LATE, **options)

    assert started["narrowed_by"] == {"step": "window", "empty": 0, "unchecked": 6}
    assert started["work"] == 6
    assert chain_lines(started)[0] == "window: checking 6 items for data in the window"
    assert [d["progress"]["unchecked"] for d in done] == [5, 4, 3, 2, 1, 0]
    assert [d["progress"]["with_data"] for d in done] == [0, 0, 0, 0, 1, 2]
    assert all(d["progress"]["eta_seconds"] is None for d in done[:-1])
    if options == {"use_span_index": False}:
        assert [d["progress"]["work"] for d in done] == [5, 4, 3, 2, 2, 2]


def test_a_run_only_checks_every_file(tmp_path):
    _run(tmp_path, LATE, targets=["seg", "plan", "sv"])
    started, _, _ = _watched(tmp_path, LATE, targets=["window"], only=True)
    assert started["narrowed_by"] == {"step": "window", "empty": 0, "unchecked": 6}
    assert started["members"]["sv"]["cached"] == 6


def test_a_rerun_is_settled_from_the_start(tmp_path):
    """The chain still runs for its collector, whose own entry is dropped."""
    _run(tmp_path, EARLY)
    shutil.rmtree(tmp_path / "cache" / "total", ignore_errors=True)

    started, done, sink = _watched(tmp_path, EARLY)

    assert started["work"] == 0
    assert chain_lines(started) == [
        "window: 2 of 6 items have data in the window; 4 skipped",
        "sv, window: not needed",
        "count: cached in user, 2 of 2 items",
    ]
    assert done[-1]["progress"] == {
        "done": 6, "work_done": 0, "work": 0, "unchecked": 0, "with_data": 2,
        "eta_seconds": None,
    }
    ends = {e.data["step"]: e.data for e in sink.of("step_finished")}
    assert ends["count"]["instances"]["empty_cached"] == 4
    assert all(ends[s]["summarized"] for s in ("sv", "window", "count"))

    # Without the index nothing says what the window left, and nothing checks.
    started, _, _ = _watched(tmp_path, EARLY, use_span_index=False)
    assert started["narrowed_by"] is None


def test_a_window_that_keeps_every_file_is_not_reported(tmp_path):
    everything = [{"start": "2024-10-15T00:00:00", "end": "2024-10-15T06:00:00"}]
    started, done, _ = _watched(
        tmp_path, everything, text=_recipe(allow_empty=False)
    )
    assert started["narrowed_by"] is None
    assert chain_lines(started) == ["sv, window, count: 6 items to compute"]
    assert done[-1]["progress"]["with_data"] is None


def test_a_file_the_window_misses_between_pings_stops_counting_as_work(tmp_path):
    _run(tmp_path, EARLY)
    started, done, _ = _watched(tmp_path, GAP)
    assert started["work"] == 1
    last = done[-1]["progress"]
    assert (last["work_done"], last["work"], last["with_data"]) == (0, 0, 0)


def test_the_forecast_lists_the_cache_no_more_than_before(tmp_path, monkeypatch):
    """One listing per member, and the span index's own of the input."""
    _run(tmp_path, EARLY)
    listed: collections.Counter = collections.Counter()
    real = CheckpointManager.entry_keys

    def entry_keys(self, step_id):
        listed[step_id] += 1
        return real(self, step_id)

    monkeypatch.setattr(CheckpointManager, "entry_keys", entry_keys)
    _run(tmp_path, LATE)
    assert listed == {"sv": 2, "window": 1, "count": 1}


def test_the_forecast_names_the_tier_that_holds_the_input(tmp_path):
    """As for a survey's Sv, read from the shared cache."""
    survey = str(tmp_path / "survey")
    _run(tmp_path, EARLY, survey_cache_dir=survey, cache_write_tier="survey",
         targets=["sv"])
    started, _, _ = _watched(tmp_path, LATE, survey_cache_dir=survey)
    assert started["members"]["sv"]["tier"] == "survey"
    assert "sv: cached in survey, 2 of 2 items" in chain_lines(started)


# ---------------------------------------------------------------------------
# Remote reads and idle instances
# ---------------------------------------------------------------------------


def test_a_remote_chunk_is_read_once_per_file(tmp_path, memory_fs, monkeypatch):
    """Two computes on one loaded Sv download its data once, and only if asked."""
    _curated_run(tmp_path, EARLY)
    tiers = dict(user_cache_dir=USER_ROOT, survey_cache_dir=SURVEY_ROOT)
    kept = []
    real = CheckpointManager.load

    def load(self, step_id, **kwargs):
        kept.append((step_id, kwargs.get("keep_reads", False)))
        return real(self, step_id, **kwargs)

    monkeypatch.setattr(CheckpointManager, "load", load)
    result = _run(tmp_path, LATE, **tiers)
    assert ("sv", True) in kept
    assert result.outputs["total"]["n"] == 10

    (meta, *_) = sorted(memory_fs.glob("span/survey/sv/*/meta.json"))
    data = json.loads(memory_fs.cat(meta))
    manager = CheckpointManager(SURVEY_ROOT, {"sv": "base"})
    reads = []
    real_cat = type(memory_fs).cat_file

    def cat_file(self, path, *args, **kwargs):
        if "/Sv/" in path and not path.rsplit("/", 1)[1].startswith((".z", "zarr")):
            reads.append(path)
        return real_cat(self, path, *args, **kwargs)

    monkeypatch.setattr(type(memory_fs), "cat_file", cat_file)
    for keep, expected in ((True, 1), (False, 2)):
        ds = real(manager, "sv", instance_hash=data["step_hash"], keep_reads=keep)
        ds = ds["ds_Sv"]
        assert not reads, "opening it reads no data"
        assert float(ds.Sv.sum()) == float(ds.Sv.sum())
        assert len(reads) == expected
        reads.clear()


def test_a_zarr_cache_store_that_cannot_be_built_reads_normally(
    tmp_path, memory_fs, monkeypatch
):
    """A changed experimental zarr API turns reading once off, not the load."""
    import zarr.experimental.cache_store as cache_store

    def changed(*args, **kwargs):
        raise TypeError("unexpected keyword argument 'max_size'")

    _curated_run(tmp_path, EARLY)
    (meta, *_) = sorted(memory_fs.glob("span/survey/sv/*/meta.json"))
    data = json.loads(memory_fs.cat(meta))
    manager = CheckpointManager(SURVEY_ROOT, {"sv": "base"})
    expected = manager.load("sv", instance_hash=data["step_hash"])["ds_Sv"]

    monkeypatch.setattr(cache_store, "CacheStore", changed)
    loaded = manager.load("sv", instance_hash=data["step_hash"], keep_reads=True)

    assert float(loaded["ds_Sv"].Sv.sum()) == float(expected.Sv.sum())


def test_a_skipped_member_does_not_stop_reading_once(tmp_path, memory_fs, monkeypatch):
    """offset feeds sv, is not saved, and counts as read outside the chain.

    As HB1603's ep_add_depth, which a chain member the target leaves out reads.
    """
    monkeypatch.setattr(helpers, "file_offset", lambda item: item)
    text = _recipe_with_offset()
    offset = text[text.index("  - id: offset\n") : text.index("  - id: window\n")]
    offset = offset.replace("    checkpoint: always\n", "")
    head, tail = _recipe().split("  - id: sv\n")
    tail = tail.replace("${_item}", "${offset.n}", 1)
    text = head + offset + "  - id: sv\n" + tail
    tiers = dict(user_cache_dir=USER_ROOT, survey_cache_dir=SURVEY_ROOT)
    _run(tmp_path, EARLY, text=text, cache_write_tier="survey", **tiers)
    real = tasks._externally_read_members
    monkeypatch.setattr(
        tasks, "_externally_read_members", lambda *args: real(*args) | {"offset"}
    )
    kept = []
    real_load = TieredCheckpointStore.load

    def load(self, step_id, **kwargs):
        kept.append((step_id, kwargs.get("keep_reads", False)))
        return real_load(self, step_id, **kwargs)

    monkeypatch.setattr(TieredCheckpointStore, "load", load)

    result = _run(tmp_path, LATE, text=text, **tiers)

    assert result.outputs["total"]["n"] == 10
    assert [keep for step, keep in kept if step == "sv"] == [True, True]


def test_idle_files_are_not_sent_to_the_dask_workers(tmp_path, monkeypatch):
    pytest.importorskip("distributed")
    from aa_recipe_manager.executor.engine.backends.dask import DaskBackend

    options = dict(executor="dask", executor_options={"n_workers": 2})
    _run(tmp_path, EARLY, **options)
    sent = []
    real = DaskBackend.submit

    def submit(self, task, **kwargs):
        sent.append(getattr(task, "instance_index", None))
        return real(self, task, **kwargs)

    monkeypatch.setattr(DaskBackend, "submit", submit)

    result = _run(tmp_path, LATE, **options)

    assert [i for i in sent if i is not None] == [4, 5]
    assert result.outputs["count"]["n"] == [None, None, None, None, 4, 6]
    assert len(_recorded_empty(tmp_path / "cache", "count")) == 6 + 2


def test_a_cached_member_does_not_force_worker_processes(tmp_path, monkeypatch):
    """sv asks for processes, as read_raw does, but loads from the cache."""
    pytest.importorskip("distributed")
    from aa_recipe_manager.executor.engine.backends.dask import DaskBackend

    ask = "    execution:\n      dask_config: {scheduler: processes}\n"
    text = _recipe().replace("  - id: sv\n", "  - id: sv\n" + ask)
    _run(tmp_path, EARLY, text=text)
    kinds = []
    real = DaskBackend._target_kind

    def target_kind(self, config):
        kinds.append(real(self, config))
        return kinds[-1]

    monkeypatch.setattr(DaskBackend, "_target_kind", target_kind)
    options = dict(executor="dask", executor_options={"n_workers": 2})

    result = _run(tmp_path, LATE, text=text, **options)

    assert set(kinds) == {"threads"}
    assert result.outputs["total"]["n"] == 10


def test_saved_windows_nothing_has_opened_are_not_counted_as_data(
    tmp_path, monkeypatch
):
    """Old entries of nulls, with no span index to say which files have data."""
    text = _recipe(save_window=True)
    with monkeypatch.context() as patch:
        _save_empties_as_entries(patch)
        _run(tmp_path, EARLY, text=text)
    events = []
    sink = CallbackEventSink(events.append)

    changed = _recipe(save_window=True, fail_on=99)
    _run(tmp_path, EARLY, text=changed, use_span_index=False, events=sink)

    (started,) = [e.data for e in events if e.kind == "chain_started"]
    assert started["narrowed_by"] is None
