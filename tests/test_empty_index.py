# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""The empty instance index file: one list of empty instances per step hash."""

from __future__ import annotations

import json

import pytest

from aa_recipe_manager.executor.checkpoint import CheckpointManager
from aa_recipe_manager.executor.empties import (
    EMPTY_INDEX_DIR,
    drop_empty_entries,
    drop_empty_index,
    empty_index_location,
    merge_empty_index,
    read_empty_index,
)
from aa_recipe_manager.executor.tiered import TieredCheckpointStore
from aa_recipe_manager.storage import StorageLocation

HASH = "a" * 64
OTHER = "b" * 64


def _root(tmp_path) -> StorageLocation:
    return StorageLocation.parse(str(tmp_path / "cache"))


def test_the_index_adds_and_removes_instances(tmp_path):
    root = _root(tmp_path)
    assert read_empty_index(root, "count", HASH) == set()

    assert merge_empty_index(root, "count", HASH, {"h1": True, "h2": True}, ["n"]) == 2
    assert merge_empty_index(root, "count", HASH, {"h1": True}) == 0
    assert read_empty_index(root, "count", HASH) == {"h1", "h2"}

    assert merge_empty_index(root, "count", HASH, {"h2": False, "h3": True}) == 2
    assert read_empty_index(root, "count", HASH) == {"h1", "h3"}
    data = json.loads(empty_index_location(root, "count", HASH).read_text())
    assert data["outputs"] == ["n"], "kept when a later merge names none"
    assert data["instances"] == ["h1", "h3"]


def test_removing_an_instance_that_is_not_recorded_writes_nothing(tmp_path):
    root = _root(tmp_path)
    assert merge_empty_index(root, "count", HASH, {"h1": False}) == 0
    assert not (tmp_path / "cache" / EMPTY_INDEX_DIR).exists()


def test_the_index_ignores_another_hash_and_an_unreadable_file(tmp_path):
    root = _root(tmp_path)
    merge_empty_index(root, "count", HASH, {"h1": True})
    location = empty_index_location(root, "count", HASH)

    assert read_empty_index(root, "count", OTHER) == set()
    data = json.loads(location.read_text())
    location.write_text(json.dumps({**data, "step_hash": OTHER}))
    assert read_empty_index(root, "count", HASH) == set()
    location.write_text("not json")
    assert read_empty_index(root, "count", HASH) == set()
    # An unreadable file is replaced by the next merge.
    assert merge_empty_index(root, "count", HASH, {"h2": True}) == 1
    assert read_empty_index(root, "count", HASH) == {"h2"}


def test_dropping_entries_keeps_the_others_and_deletes_an_emptied_file(tmp_path):
    root = _root(tmp_path)
    merge_empty_index(root, "count", HASH, {"h1": True, "h2": True}, ["n"])

    assert drop_empty_entries(root, "count", HASH, {"h1", "h9"}) == 1
    assert read_empty_index(root, "count", HASH) == {"h2"}
    assert drop_empty_entries(root, "count", HASH, {"h2"}) == 1
    assert not empty_index_location(root, "count", HASH).exists()
    assert drop_empty_entries(root, "count", HASH, {"h2"}) == 0


def test_the_last_instance_removed_by_a_merge_deletes_the_file(tmp_path):
    root = _root(tmp_path)
    merge_empty_index(root, "count", HASH, {"h1": True})
    assert merge_empty_index(root, "count", HASH, {"h1": False}) == 1
    assert not empty_index_location(root, "count", HASH).exists()


def test_changing_a_file_that_cannot_be_read_raises_and_keeps_it(tmp_path, monkeypatch):
    root = _root(tmp_path)
    merge_empty_index(root, "count", HASH, {"h1": True})

    def fail(self, *args, **kwargs):
        raise OSError("out of reach")

    monkeypatch.setattr(StorageLocation, "read_text", fail)
    with pytest.raises(OSError):
        drop_empty_entries(root, "count", HASH, {"h1"})
    with pytest.raises(OSError):
        merge_empty_index(root, "count", HASH, {"h2": True})
    monkeypatch.undo()
    assert read_empty_index(root, "count", HASH) == {"h1"}, "left as it was"


def test_dropping_the_index_removes_one_hash_and_tolerates_none(tmp_path):
    root = _root(tmp_path)
    merge_empty_index(root, "count", HASH, {"h1": True})
    merge_empty_index(root, "count", OTHER, {"h1": True})

    drop_empty_index(root, "count", HASH)
    drop_empty_index(root, "count", HASH)

    assert read_empty_index(root, "count", HASH) == set()
    assert read_empty_index(root, "count", OTHER) == {"h1"}


def test_the_store_reads_each_tier_at_the_current_hash(tmp_path):
    user = CheckpointManager(str(tmp_path / "user"), {"count": HASH})
    survey = CheckpointManager(str(tmp_path / "survey"), {"count": HASH})
    store = TieredCheckpointStore(user=user, survey=survey, write_tier="user")
    merge_empty_index(survey.location, "count", HASH, {"h1": True})
    merge_empty_index(user.location, "count", OTHER, {"h2": True})

    assert store.empty_instances("count") == {"survey": {"h1"}}
    assert store.empty_instances("count", OTHER) == {"user": {"h2"}}
    assert store.empty_instances("unknown") == {}
