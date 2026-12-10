# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""Run events: order, content, log capture, sinks and the CLI stream."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

import _stage9_helpers as H
from aa_recipe_manager import api
from aa_recipe_manager.cli import _CLIProgress, main
from aa_recipe_manager.events import (
    EVENT_KINDS,
    CallbackEventSink,
    JsonlEventSink,
    MemoryEventSink,
    ProgressEventSink,
    RunEvent,
    chain_lines,
    instance_line,
)
from aa_recipe_manager.exceptions import PipelineExecutionError
from aa_recipe_manager.executor import SequentialExecutor
from aa_recipe_manager.model.types import ParamDeclaration

FIXTURES = Path(__file__).parent / "fixtures" / "client_recipes"


def _one_step(callable_name: str, step_id: str = "x"):
    return H.build(
        [
            H.step(
                step_id,
                callable_name,
                params={"x": 3},
                param_decls={"x": ParamDeclaration(type="int")},
                out_ports={"out": H.INT},
                output_map={"out": "__return__"},
            )
        ]
    )


def _step_events(sink: MemoryEventSink, step_id: str) -> list[RunEvent]:
    return [e for e in sink.events if e.data.get("step") == step_id]


def test_event_order_for_a_small_recipe(tmp_path):
    sink = MemoryEventSink()
    result = api.execute(FIXTURES / "flat.yaml", user_cache_dir=tmp_path, events=sink)
    kinds = [e.kind for e in sink.events]
    assert kinds[:2] == ["run_started", "plan"]
    assert kinds[-1] == "run_finished"
    assert all(kind in EVENT_KINDS for kind in kinds)
    assert [e.seq for e in sink.events] == list(range(1, len(sink.events) + 1))
    assert all(e.run_id == result.run_id for e in sink.events)

    started = sink.of("run_started")[0].data
    assert started["recipe"] == "client_flat"
    assert started["recipe_path"] == str(FIXTURES / "flat.yaml")
    assert started["mode"] == "all"
    assert started["executor"] == "inline"
    assert started["step_count"] == started["total_steps"] == 3

    # The one end per start guarantee of a run that completes.
    for event in sink.of("step_started"):
        later = [
            e for e in sink.events
            if e.seq > event.seq
            and e.kind in ("step_finished", "step_failed")
            and e.data["step"] == event.data["step"]
        ]
        assert len(later) == 1
    finished = sink.of("run_finished")[0].data
    assert finished["status"] == "completed"
    assert finished["executed"] == ["start", "bump", "scaled"]
    assert finished["manifest"] == str(result.manifest_file)


def test_dispositions_in_events_equal_manifest(tmp_path):
    for _ in range(2):
        sink = MemoryEventSink()
        result = api.execute(
            FIXTURES / "flat.yaml",
            user_cache_dir=tmp_path,
            checkpoint_mode="eager",
            events=sink,
        )
        manifest = json.loads(Path(result.manifest_file).read_text(encoding="utf-8"))
        from_events = {
            e.data["step"]: e.data["disposition"] for e in sink.of("step_finished")
        }
        from_manifest = {
            sid: step["disposition"] for sid, step in manifest["steps"].items()
        }
        assert from_events == from_manifest
    assert set(from_events.values()) == {"hit-user-cache", "pruned"}
    plan = sink.of("plan")[0].data["steps"]
    assert plan["scaled"] == {
        "hash": result.step_dispositions["scaled"].step_hash,
        "planned": "load",
        "tier": "user",
    }


def test_mapped_step_emits_one_instance_finished_per_instance(tmp_path):
    sink = MemoryEventSink()
    api.execute(FIXTURES / "mapped.yaml", user_cache_dir=tmp_path, events=sink)
    instances = sink.of("instance_finished")
    assert [e.data["instance"] for e in instances] == [0, 1, 2]
    assert all(e.data["step"] == "proc" for e in instances)
    assert all(e.data["count"] == 3 for e in instances)
    assert instances[0].data["members"] == {"proc": "computed", "proc2": "computed"}

    started = [e for e in sink.of("step_started") if e.data["step"] == "proc"][0]
    assert started.data["instances"] == 3
    assert started.data["chain"] == ["proc", "proc2"]
    finished = [e for e in sink.of("step_finished") if e.data["step"] == "proc"][0]
    assert finished.data["instances"] == {
        "count": 3, "computed": 3, "cached": 0, "skipped": 0,
        "empty_computed": 0, "empty_cached": 0,
    }
    assert len(finished.data["instance_seconds"]) == 3


def test_log_text_is_tagged_with_its_step(tmp_path):
    sink = MemoryEventSink()
    result = SequentialExecutor().execute(
        _one_step("noisy"), user_cache_dir=tmp_path / "cache", events=sink
    )
    logs = [e for e in sink.of("log") if e.data["step"] == "x"]
    text = "".join(e.data["text"] for e in logs)
    assert "noisy-start x=3" in text
    assert all(e.data["buffered"] is False for e in logs)
    assert all(e.data["stream"] == "stdout" for e in logs)
    assert "noisy-start x=3" in Path(result.log_file).read_text(encoding="utf-8")


def test_log_lines_are_batched_per_write_and_flushed_at_step_end(tmp_path):
    sink = MemoryEventSink()
    SequentialExecutor().execute(
        _one_step("partial_lines"), user_cache_dir=tmp_path / "cache", events=sink
    )
    logs = [e for e in sink.of("log") if e.data["step"] == "x"]
    texts = [e.data["text"] for e in logs]
    assert "".join(texts) == "first line\nsecond line\ntail"
    assert texts[-1] == "tail"
    assert all(text.endswith("\n") for text in texts[:-1])
    finished = [e for e in sink.of("step_finished") if e.data["step"] == "x"][0]
    assert logs[-1].seq < finished.seq


def test_step_failed_carries_traceback_and_run_finished_failed(tmp_path):
    sink = MemoryEventSink()
    with pytest.raises(PipelineExecutionError):
        SequentialExecutor().execute(
            _one_step("boom"), user_cache_dir=tmp_path / "cache", events=sink
        )
    failed = sink.of("step_failed")[0].data
    assert failed["step"] == "x"
    assert failed["error_type"] == "PipelineExecutionError"
    assert "boom" in failed["traceback"]
    assert failed["seconds"] >= 0.0
    finished = sink.events[-1]
    assert finished.kind == "run_finished"
    assert finished.data["status"] == "failed"
    assert finished.data["error_type"] == "PipelineExecutionError"
    assert "boom" in finished.data["message"]


def test_backend_failure_still_ends_with_run_finished(tmp_path):
    class _NoBackend(SequentialExecutor):
        def _make_backend(self):
            raise ImportError("backend unavailable")

    sink = MemoryEventSink()
    with pytest.raises(ImportError):
        _NoBackend().execute(
            _one_step("inc"), user_cache_dir=tmp_path / "cache", events=sink
        )
    finished = sink.events[-1]
    assert finished.kind == "run_finished"
    assert (finished.data["status"], finished.data["error_type"]) == (
        "failed", "ImportError",
    )


def test_unknown_target_fails_before_anything_is_written(tmp_path):
    from aa_recipe_manager.exceptions import UnknownStepError

    sink = MemoryEventSink()
    with pytest.raises(UnknownStepError):
        SequentialExecutor().execute(
            _one_step("inc"), user_cache_dir=tmp_path / "cache",
            targets=["nope"], events=sink,
        )
    assert [e.kind for e in sink.events] == ["run_finished"]
    assert not (tmp_path / "outputs").exists()


def test_mapped_failure_names_the_chain(tmp_path):
    sink = MemoryEventSink()
    with pytest.raises(PipelineExecutionError):
        SequentialExecutor().execute(
            H.build(H.map_collect_steps(mapped_callable="boom")),
            user_cache_dir=tmp_path / "cache",
            events=sink,
        )
    failed = sink.of("step_failed")[0].data
    assert (failed["step"], failed["chain"]) == ("proc", ["proc"])


def test_blockers_agree_across_run_log_plan_event_and_preview(tmp_path):
    recipe = FIXTURES / "flat.yaml"
    cache = tmp_path / "cache"
    sink = MemoryEventSink()
    result = api.execute(
        recipe, user_cache_dir=cache, checkpoint_steps=["bump"], events=sink
    )
    preview = api.plan_preview(
        recipe, user_cache_dir=tmp_path / "fresh", checkpoint_steps=["bump"]
    )
    assert sink.of("plan")[0].data["blockers"] == ["start"]
    assert preview.blockers == ["start"]
    assert (
        "these steps are not saved, so later runs start before them: start"
        in result.logs
    )


def test_a_sink_that_prints_is_not_tapped_again(tmp_path):
    seen: list[RunEvent] = []

    def printing(event: RunEvent) -> None:
        seen.append(event)
        if event.kind == "log":
            print(f"sink saw {event.data['text']!r}")

    SequentialExecutor().execute(
        _one_step("noisy"),
        user_cache_dir=tmp_path / "cache",
        events=CallbackEventSink(printing),
    )
    logs = [e for e in seen if e.kind == "log"]
    assert logs
    assert not any("sink saw" in e.data["text"] for e in logs)
    assert seen[-1].kind == "run_finished"


def test_argument_error_still_ends_with_run_finished():
    sink = MemoryEventSink()
    with pytest.raises(ValueError):
        SequentialExecutor().execute(
            _one_step("inc"), log_destination="nowhere", events=sink
        )
    assert [e.kind for e in sink.events] == ["run_finished"]
    assert sink.events[0].data["status"] == "failed"


def test_jsonl_sink_round_trips(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text('{"earlier": true}\n', encoding="utf-8")
    memory = MemoryEventSink()

    def both(event: RunEvent) -> None:
        memory.emit(event)
        jsonl.emit(event)

    with JsonlEventSink(path) as jsonl:
        api.execute(
            FIXTURES / "flat.yaml",
            user_cache_dir=tmp_path / "cache",
            events=CallbackEventSink(both),
        )
    lines = path.read_text(encoding="utf-8").splitlines()
    assert lines[0] == '{"earlier": true}'
    read = [RunEvent.from_dict(json.loads(line)) for line in lines[1:]]
    assert [(e.seq, e.kind) for e in read] == [(e.seq, e.kind) for e in memory.events]
    assert read[-1].to_dict() == json.loads(json.dumps(memory.events[-1].to_dict()))


def test_progress_event_sink_prints_the_cli_lines(tmp_path, capsys):
    sink = MemoryEventSink()
    api.execute(
        FIXTURES / "mapped.yaml",
        user_cache_dir=tmp_path,
        progress=_CLIProgress(),
        events=sink,
    )
    direct = capsys.readouterr().out.splitlines()
    replay = ProgressEventSink(_CLIProgress())
    for event in sink.events:
        replay.emit(event)
    assert capsys.readouterr().out.splitlines() == direct
    assert direct[0] == "[1/4] seg ... start"


def test_sink_failure_does_not_fail_the_run(tmp_path):
    def broken(event: RunEvent) -> None:
        if event.kind == "plan":
            raise OSError("disk full")

    result = api.execute(
        FIXTURES / "flat.yaml",
        user_cache_dir=tmp_path,
        events=CallbackEventSink(broken),
    )
    assert result.executed_steps == ["start", "bump", "scaled"]
    assert "warning: event sink failed: OSError('disk full')" in result.logs


_CONSOLE_RECIPE = """
recipe:
  name: console_note
  version: "1.0"
  schema_version: "1"
steps:
  - id: start
    op: custom
    custom_spec:
      description: Return the constant 7.
      callable_path: _stage9_helpers.const7
      outputs:
        v: {type: int}
      output_map: {v: __return__}
      dependency: {name: pytest, version: ">=7.0", source: pypi}
  - id: note
    op: custom
    inputs:
      x: ${start.v}
    custom_spec:
      description: Print to the terminal.
      callable_path: _stage9_helpers.console_note
      inputs:
        x: {type: int}
      outputs:
        out: {type: int}
      output_map: {out: __return__}
      dependency: {name: pytest, version: ">=7.0", source: pypi}
"""


def test_cli_events_to_stdout_is_pure_jsonl(cli_runner, tmp_path):
    ran = cli_runner.invoke(
        main,
        [
            "run", str(FIXTURES / "flat.yaml"),
            "--user-cache-dir", str(tmp_path / "cache"),
            "--to", "bump",
            "--events", "-",
        ],
    )
    assert ran.exit_code == 0, ran.output
    events = [json.loads(line) for line in ran.stdout.splitlines()]
    assert events[0]["kind"] == "run_started"
    assert events[0]["data"]["targets"] == ["bump"]
    assert events[-1]["kind"] == "run_finished"
    assert "[1/2] start ... start" in ran.stderr
    assert "Outside the target: 1 step(s)" in ran.stderr

    recipe = tmp_path / "console.yaml"
    recipe.write_text(_CONSOLE_RECIPE, encoding="utf-8")
    ran = cli_runner.invoke(
        main,
        ["run", str(recipe), "--user-cache-dir", str(tmp_path / "c2"), "--events", "-"],
    )
    assert ran.exit_code == 0, ran.output
    for line in ran.stdout.splitlines():
        json.loads(line)
    assert "console-note x=7" in ran.stderr


def test_cli_events_to_file(cli_runner, tmp_path):
    path = tmp_path / "run.jsonl"
    ran = cli_runner.invoke(
        main,
        [
            "run", str(FIXTURES / "flat.yaml"),
            "--user-cache-dir", str(tmp_path / "cache"),
            "--events", str(path),
        ],
    )
    assert ran.exit_code == 0, ran.output
    assert "[1/3] start ... start" in ran.stdout
    kinds = [json.loads(line)["kind"] for line in path.read_text().splitlines()]
    assert kinds[0] == "run_started" and kinds[-1] == "run_finished"


@pytest.mark.slow
def test_process_worker_logs_arrive_buffered(tmp_path, monkeypatch):
    pytest.importorskip("dask.distributed")
    monkeypatch.setenv(
        "PYTHONPATH",
        os.path.dirname(__file__) + os.pathsep + os.environ.get("PYTHONPATH", ""),
    )
    from aa_recipe_manager.executor.dask_executor import DaskExecutor

    sink = MemoryEventSink()
    try:
        DaskExecutor("processes", n_workers=1, threads_per_worker=1).execute(
            _one_step("noisy"), user_cache_dir=tmp_path / "cache", events=sink
        )
    except Exception as exc:  # a locked-down box may forbid spawning
        pytest.skip(f"process cluster unavailable: {exc}")
    logs = [e for e in sink.of("log") if e.data["step"] == "x"]
    assert logs and all(e.data["buffered"] is True for e in logs)
    assert "noisy-start x=3" in logs[0].data["text"]


def test_dask_thread_logs_stream_live(tmp_path):
    pytest.importorskip("dask.distributed")
    from aa_recipe_manager.executor.dask_executor import DaskExecutor

    sink = MemoryEventSink()
    DaskExecutor("threads", n_workers=1, threads_per_worker=2).execute(
        _one_step("noisy"), user_cache_dir=tmp_path / "cache", events=sink
    )
    logs = [e for e in sink.of("log") if e.data["step"] == "x"]
    assert logs and all(e.data["buffered"] is False for e in logs)
    assert "noisy-start x=3" in "".join(e.data["text"] for e in logs)


def test_untargeted_steps_have_no_step_events_but_appear_in_plan_and_run_finished(
    tmp_path,
):
    sink = MemoryEventSink()
    api.execute(
        FIXTURES / "flat.yaml", user_cache_dir=tmp_path, targets=["bump"], events=sink
    )
    assert _step_events(sink, "scaled") == []
    assert sink.of("plan")[0].data["steps"]["scaled"]["planned"] == "untargeted"
    assert sink.of("run_finished")[0].data["untargeted"] == ["scaled"]
    started = sink.of("run_started")[0].data
    assert (started["mode"], started["step_count"], started["total_steps"]) == (
        "to", 2, 3,
    )
    assert [e.data["index"] for e in sink.of("step_started")] == [1, 2]
    assert all(e.data["total"] == 2 for e in sink.of("step_started"))


def test_a_failed_save_inside_a_chain_names_the_member_and_instance(
    tmp_path, monkeypatch
):
    from aa_recipe_manager.executor.tiered import TieredCheckpointStore

    real = TieredCheckpointStore.save

    def failing(self, step_id, outputs, **kwargs):
        if step_id == "proc2":
            raise OSError("disk full")
        return real(self, step_id, outputs, **kwargs)

    monkeypatch.setattr(TieredCheckpointStore, "save", failing)
    sink = MemoryEventSink()
    with pytest.raises(OSError):
        api.execute(
            FIXTURES / "mapped.yaml",
            user_cache_dir=tmp_path / "cache",
            checkpoint_mode="eager",
            events=sink,
        )
    failed = sink.of("step_failed")[0].data
    assert (failed["step"], failed["instance"], failed["item"]) == ("proc2", 0, 10)
    assert failed["error_type"] == "OSError"


def test_cli_names_the_member_a_raw_error_came_from(
    cli_runner, tmp_path, monkeypatch
):
    from aa_recipe_manager.executor.tiered import TieredCheckpointStore

    def failing(self, step_id, outputs, **kwargs):
        raise FileNotFoundError("no such file: x.partial")

    monkeypatch.setattr(TieredCheckpointStore, "save", failing)
    ran = cli_runner.invoke(
        main,
        ["run", str(FIXTURES / "mapped.yaml"), "--user-cache-dir",
         str(tmp_path / "cache"), "--to", "proc"],
    )
    assert ran.exit_code == 1
    assert "Step 'proc' failed (instance 0, 10):" in ran.output


# ---------------------------------------------------------------------------
# What a chain will do, and how far it has got
# ---------------------------------------------------------------------------


def _counts(compute=0, cached=0, empty=0, skipped=0, tier=None) -> dict:
    return {
        "compute": compute, "cached": cached, "empty": empty, "skipped": skipped,
        "tier": tier,
    }


def _chain(members: dict, narrowed=None, unit="file", instances=3322) -> dict:
    return {
        "step": next(iter(members)), "chain": list(members), "instances": instances,
        "unit": unit, "work": 0, "narrowed_by": narrowed, "members": members,
    }


_DIVE = [
    "dive_sv", "dive_depth", "dive_mask", "dive_clean", "dive_crop", "dive_freq",
    "dive_smooth", "dive_bin", "dive_remove_noise",
]


def test_chain_lines_for_a_window_the_span_index_settled():
    skipped, cached = _counts(skipped=3322), _counts(cached=6, skipped=3316)
    data = _chain(
        {
            "read_raw": skipped, "combine_raw": skipped, "extract_cal_params": skipped,
            "compute_sv": {**cached, "tier": "survey"},
            "compute_transducer_depth": {**cached, "tier": "survey"},
            **{mid: _counts(compute=6, empty=3316) for mid in _DIVE},
        },
        {"step": "dive_sv", "empty": 3316, "unchecked": 0},
    )
    assert chain_lines(data) == [
        "dive_sv: 6 of 3322 files have data in the window; 3316 skipped",
        "read_raw, combine_raw, extract_cal_params: not needed",
        "compute_sv, compute_transducer_depth: cached in survey, 6 of 6 files",
        "dive_sv to dive_remove_noise (9 steps): 6 files to compute",
    ]


def test_chain_lines_while_the_window_is_not_known():
    data = _chain(
        {
            "compute_sv": _counts(compute=22, cached=3300, tier="survey"),
            **{mid: _counts(compute=3322) for mid in _DIVE},
        },
        {"step": "dive_sv", "empty": 0, "unchecked": 3322},
    )
    assert chain_lines(data) == [
        "dive_sv: checking 3322 files for data in the window",
        "compute_sv: cached in survey, 3300 of 3322 files",
        "compute_sv: 22 files to compute",
        "dive_sv to dive_remove_noise (9 steps): up to 3322 files to compute",
    ]
    data["narrowed_by"] = {"step": "dive_sv", "empty": 3000, "unchecked": 1}
    assert chain_lines(data)[0] == (
        "dive_sv: checking 1 of 3322 files for data in the window; 3000 skipped"
    )


def test_chain_lines_with_no_window_and_with_one_instance():
    assert chain_lines(_chain({"a": _counts(compute=3322)})) == [
        "a: 3322 files to compute"
    ]
    assert chain_lines(
        _chain(
            {"a": _counts(compute=1), "b": _counts(compute=1)},
            {"step": "b", "empty": 0, "unchecked": 0},
            unit="item",
            instances=1,
        )
    ) == ["b: 1 of 1 item has data in the window", "a, b: 1 item to compute"]


def test_chain_lines_name_a_range_only_for_steps_in_a_row():
    """``x`` is cached in both tiers, so no one tier is named for it."""
    compute, cached = _counts(compute=2), _counts(cached=2)
    members = dict.fromkeys("abcd", compute) | {"x": cached} | {"e": compute}
    assert chain_lines(_chain(members, instances=2)) == [
        "x: cached, 2 of 2 files",
        "a to d (4 steps), e: 2 files to compute",
    ]


def test_instance_line():
    progress = {"done": 1, "work_done": 1, "work": 6, "unchecked": 0}
    data = {
        "instance": 4, "seconds": 89.0, "unit": "file", "work": True,
        "label": "D20160814-T135002.raw", "progress": progress,
    }
    assert instance_line(data) == "file D20160814-T135002.raw ... done (89.00s), 1 of 6"
    checking = {**progress, "unchecked": 9}
    assert instance_line(
        {**data, "label": None, "unit": "item", "progress": checking}
    ) == "item 5 ... done (89.00s), 1 so far"
    assert instance_line({**data, "work": False}) is None
    recorded_before = {"step": "a", "instance": 0, "count": 3, "seconds": 1.0}
    assert instance_line(recorded_before) is None


def test_chain_started_comes_before_its_members_starts(tmp_path):
    sink = MemoryEventSink()
    api.execute(FIXTURES / "mapped.yaml", user_cache_dir=tmp_path, events=sink)
    marked = [
        (e.kind, e.data["step"], e.data.get("summarized"))
        for e in sink.events
        if e.kind in ("chain_started", "step_started", "step_finished")
    ]
    assert marked[2:7] == [
        ("chain_started", "proc", None),
        ("step_started", "proc", True),
        ("step_started", "proc2", True),
        ("step_finished", "proc", False),
        ("step_finished", "proc2", False),
    ]
    assert marked[0] == ("step_started", "seg", False)
    assert sink.of("chain_started")[0].data == {
        "step": "proc", "chain": ["proc", "proc2"], "instances": 3, "unit": "item",
        "work": 3, "narrowed_by": None,
        "members": {"proc": _counts(compute=3), "proc2": _counts(compute=3)},
    }
    done = [e.data for e in sink.of("instance_finished")]
    assert [d["label"] for d in done] == ["10", "20", "30"]
    assert all(d["work"] and d["empty"] == [] for d in done)
    assert [(d["progress"]["work_done"], d["progress"]["work"]) for d in done] == [
        (1, 3), (2, 3), (3, 3),
    ]
    assert all(d["progress"]["eta_seconds"] is not None for d in done)
    assert done[-1]["progress"]["eta_seconds"] == 0.0


def test_a_settled_chain_is_summarized_and_finishes_last(tmp_path, capsys):
    """Only proc2 is saved, so a second run to it loads it and skips proc."""
    options = dict(user_cache_dir=tmp_path, targets=["proc2"])
    api.execute(FIXTURES / "mapped.yaml", **options)
    sink = MemoryEventSink()
    api.execute(
        FIXTURES / "mapped.yaml", events=sink, progress=_CLIProgress(), **options
    )
    data = sink.of("chain_started")[0].data
    assert data["work"] == 0
    assert data["members"] == {
        "proc": _counts(skipped=3), "proc2": _counts(cached=3, tier="user"),
    }
    ends = [e for e in sink.of("step_finished") if e.data["step"] in data["chain"]]
    assert all(e.data["summarized"] for e in ends)
    assert ends[0].seq > sink.of("instance_finished")[-1].seq
    assert not any(e.data["work"] for e in sink.of("instance_finished"))
    lines = capsys.readouterr().out.splitlines()
    assert lines[-2:] == [
        "proc: not needed", "proc2: cached in user, 3 of 3 items",
    ]
    replay = ProgressEventSink(_CLIProgress())
    for event in sink.events:
        replay.emit(event)
    assert capsys.readouterr().out.splitlines() == lines


def test_a_listed_entry_that_is_not_whole_is_counted_as_work(tmp_path, capsys):
    """The forecast takes the listing at its word; the tally and the end do not."""
    options = dict(user_cache_dir=tmp_path, targets=["proc2"])
    api.execute(FIXTURES / "mapped.yaml", **options)
    next(tmp_path.glob("proc2/*/meta.json")).unlink()
    sink = MemoryEventSink()
    api.execute(
        FIXTURES / "mapped.yaml", events=sink, progress=_CLIProgress(), **options
    )
    assert sink.of("chain_started")[0].data["work"] == 0
    last = sink.of("instance_finished")[-1].data["progress"]
    assert (last["work_done"], last["work"]) == (1, 1)
    ends = {e.data["step"]: e.data for e in sink.of("step_finished")}
    assert ends["proc2"]["disposition"] == "computed"
    assert ends["proc2"]["summarized"] is False
    out = capsys.readouterr().out
    assert "1 of 1" in out and "proc2 ... ok" in out


def test_a_forced_run_and_one_with_no_store_forecast_everything(tmp_path):
    api.execute(FIXTURES / "mapped.yaml", user_cache_dir=tmp_path)
    for options in ({"force": True}, {"no_checkpoints": True}):
        sink = MemoryEventSink()
        api.execute(
            FIXTURES / "mapped.yaml", user_cache_dir=tmp_path, events=sink, **options
        )
        (started,) = sink.of("chain_started")
        assert started.data["work"] == 3
        assert started.data["members"]["proc2"] == _counts(compute=3)


def test_a_swept_chain_reports_its_combinations(tmp_path):
    from aa_recipe_manager.model.types import SweepDeclaration

    swept = H.step(
        "swept", "scale", inputs={"x": "${start.v}"}, in_ports={"x": H.INT},
        out_ports={"out": H.INT}, output_map={"out": "__return__"},
        param_decls={"factor": ParamDeclaration(type="int")},
        sweep=SweepDeclaration(param_lists={"factor": [2, 3]}),
    )
    start = H.step(
        "start", "const7", out_ports={"v": H.INT}, output_map={"v": "__return__"}
    )
    sink = MemoryEventSink()
    SequentialExecutor().execute(
        H.build([start, swept]), user_cache_dir=tmp_path, events=sink
    )
    started = sink.of("chain_started")[0].data
    assert (started["unit"], started["instances"], started["work"]) == ("item", 2, 2)
    labels = [e.data["label"] for e in sink.of("instance_finished")]
    assert labels == ["factor=2", "factor=3"]


def test_log_text_is_tagged_with_its_instance(tmp_path):
    """partial_lines leaves a held tail, which must stay with its own instance."""
    sink = MemoryEventSink()
    SequentialExecutor().execute(
        H.build(H.map_collect_steps(mapped_callable="partial_lines")),
        user_cache_dir=tmp_path,
        events=sink,
    )
    logs = [e for e in sink.of("log") if e.data["step"] == "proc"]
    texts: dict = {}
    for event in logs:
        data = event.data
        assert data["chain"] == "proc"
        key = (data["instance"], data["label"])
        texts[key] = texts.get(key, "") + data["text"]
    assert texts == {
        (i, str(10 * i + 10)): "first line\nsecond line\ntail" for i in range(3)
    }
    for done in sink.of("instance_finished"):
        own = [e for e in logs if e.data["instance"] == done.data["instance"]]
        assert own[-1].seq < done.seq


def test_a_held_partial_line_is_sent_when_the_instance_changes():
    from aa_recipe_manager.events import EventEmitter, LogTap
    from aa_recipe_manager.executor.runtime_context import (
        ChainInstance,
        execution_context,
    )

    sink = MemoryEventSink()
    tap = LogTap(EventEmitter(sink))
    for index in (0, 1):
        with execution_context(step_id="a", instance=ChainInstance("a", index)):
            tap.write("stdout", f"tail {index}")
    tap.flush()
    assert [(e.data["instance"], e.data["text"]) for e in sink.events] == [
        (0, "tail 0"), (1, "tail 1"),
    ]


def test_the_cli_lists_finished_files_only_for_a_short_chain(capsys):
    def finish(progress, work_done, work):
        progress.on_instance_end({
            "step": "a", "instance": work_done - 1, "seconds": 1.0, "unit": "file",
            "label": f"{work_done}.raw", "work": True,
            "progress": {"work_done": work_done, "work": work, "unchecked": 0},
        })

    for work, printed in ((20, 20), (21, 0), (0, 20)):
        progress = _CLIProgress()
        progress.on_chain_start(
            {**_chain({"a": _counts(compute=work)}, instances=30), "work": work}
        )
        capsys.readouterr()
        for done in range(1, 31 if work == 0 else work + 1):
            finish(progress, done, max(done, work))
        assert len(capsys.readouterr().out.splitlines()) == printed, work


def test_a_failed_instance_names_its_chain_and_label(tmp_path):
    sink = MemoryEventSink()
    with pytest.raises(PipelineExecutionError):
        SequentialExecutor().execute(
            H.build(H.map_collect_steps(mapped_callable="boom")),
            user_cache_dir=tmp_path,
            events=sink,
        )
    failed = sink.of("step_failed")[0].data
    assert (failed["head"], failed["instance"], failed["label"]) == ("proc", 0, "10")
