# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""A remote listing must not hide entries another process adds after it."""

from __future__ import annotations

from fsspec.implementations.memory import MemoryFileSystem

from aa_recipe_manager.storage import StorageLocation


class _ListingCacheFS(MemoryFileSystem):
    """Memory files behind a listing cache that ``exists`` trusts, as gcsfs does."""

    cachable = False
    store: dict = {}
    pseudo_dirs = [""]

    def ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        if path not in self.dircache:
            self.dircache[path] = super().ls(path, detail=True)
        entries = self.dircache[path]
        return entries if detail else [e["name"] for e in entries]

    def exists(self, path, **kwargs):
        path = self._strip_protocol(path)
        for folder in list(self.dircache):
            if path.startswith(folder + "/"):
                child = folder + "/" + path[len(folder) + 1:].split("/")[0]
                return any(e["name"] == child for e in self.dircache[folder])
        return super().exists(path)

    def invalidate_cache(self, path=None):
        self.dircache.pop(self._strip_protocol(path), None)


def test_an_entry_added_after_a_listing_is_found():
    fs = _ListingCacheFS()
    fs.pipe_file("/cache/step/aaa/meta.json", b"{}")
    step_dir = StorageLocation("memory://cache/step", _fs=fs, _fs_path="/cache/step")
    assert [loc.name for loc in step_dir.listdir()] == ["aaa"]

    # Another process saves an entry; this one's filesystem is not told.
    fs.pipe_file("/cache/step/bbb/meta.json", b"{}")

    meta = "/cache/step/bbb/meta.json"
    assert StorageLocation("memory:/" + meta, _fs=fs, _fs_path=meta).exists()
    assert [loc.name for loc in step_dir.listdir()] == ["aaa", "bbb"]
