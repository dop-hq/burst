"""Tests for what `--status` shows of a live run: progress, group, the watch stream."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from dop_burst.policy import (
    BurstPolicy,
    BurstProfile,
    read_policy_state,
    resolve_effective_policy,
    set_stored_profile,
)
from dop_burst.progress import ProgressFilter, progress_text, strip_progress_lines
from dop_burst.runner import execute_burst
from dop_burst.slots import ActiveRun, list_active_runs, read_finished_runs, register_active_run
from dop_burst.watch import watch_snapshots


@pytest.mark.parametrize("size", [1, 7, 1000])
def test_progress_lines_leave_the_text_however_it_is_chunked(size: int) -> None:
    seen: list[dict[str, Any]] = []
    text = (
        'a\nburst: progress={"done":1,"total":3}\nburst: exit=0\n'
        'x burst: progress={"done":9}\nburst: progress=broken\nend'
    )
    progress = ProgressFilter(seen.append)
    out = "".join(progress.feed(text[i : i + size]) for i in range(0, len(text), size))
    out += progress.flush()

    assert seen == [{"done": 1, "total": 3}]
    assert out == text.replace('burst: progress={"done":1,"total":3}\n', "")


def test_long_progress_lines_are_read_and_oversized_ones_stay_out_of_the_log(
    tmp_path: Path,
) -> None:
    seen: list[dict[str, Any]] = []
    long = {"reds": ["r" * 1000] * 12}
    text = (
        f"a\nburst: progress={json.dumps(long)}\n"
        f"burst: progress={json.dumps({'reds': 'r' * 40_000})}\nb\n"
    )
    log = tmp_path / "log.txt"
    log.write_text(text, encoding="utf-8")
    strip_progress_lines(log)

    assert ProgressFilter(seen.append).feed(text) == "a\nb\n"
    assert seen == [long]
    assert log.read_text(encoding="utf-8") == "a\nb\n"


def test_a_local_run_shows_its_progress_and_shares_its_group(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    script = (
        "import os, pathlib, time\n"
        'print(\'burst: progress={"done":2,"total":4}\', flush=True)\n'
        "print('hello', os.environ['DOP_BURST_GROUP'], flush=True)\n"
        f"f = pathlib.Path({str(tmp_path / 'go')!r})\n"
        f"runs = pathlib.Path({str(cache / 'runs')!r})\n"
        "end = time.time() + 5\n"
        "while time.time() < end and '\"done\": 2' not in "
        "''.join(p.read_text() for p in runs.glob('*.json')): time.sleep(0.02)\n"
        "f.write_text(''.join(p.read_text() for p in runs.glob('*.json')))\n"
    )
    code, _ = execute_burst(
        cmd=[sys.executable, "-c", script],
        cwd=tmp_path,
        policy=BurstPolicy(local_workers=2),
        mode_override="never",
        env={"PATH": "/usr/bin", "DOP_BURST_GROUP": "g1"},
        cache_dir=cache,
        quiet=True,
    )
    assert code == 0
    live = ActiveRun.model_validate_json((tmp_path / "go").read_text(encoding="utf-8"))
    assert live.progress == {"done": 2, "total": 4}
    (done,) = read_finished_runs(cache)
    assert done.group == live.group == "g1"
    assert done.log_path is not None
    assert Path(done.log_path).read_text(encoding="utf-8") == "hello g1\n"


def test_a_profile_set_for_minutes_gives_way_to_the_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = BurstPolicy(
        profiles={"fast": BurstProfile(), "calm": BurstProfile()}, default_profile="calm"
    )
    set_stored_profile(tmp_path, policy, "fast", minutes=60)
    assert resolve_effective_policy(policy, tmp_path, env={}).profile == "fast"

    later = time.time() + 61 * 60
    monkeypatch.setattr("dop_burst.policy.time.time", lambda: later)
    assert resolve_effective_policy(policy, tmp_path, env={}).profile == "calm"
    assert read_policy_state(tmp_path).profile_until is None


def test_watch_writes_at_once_and_after_a_change_only(tmp_path: Path) -> None:
    written: list[str] = []
    ticks = 0

    def sleep(_seconds: float) -> None:
        nonlocal ticks
        ticks += 1
        if ticks == 3:
            register_active_run(
                tmp_path,
                ActiveRun(
                    run_id="r1", pid=1, mode="local", cmd=["x"], cwd="/", started_at=time.time()
                ),
            )
        if ticks == 6:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        watch_snapshots(
            tmp_path,
            None,
            lambda: json.dumps([r.run_id for r in list_active_runs(tmp_path)]),
            written.append,
            sleep=sleep,
        )
    assert written == ["[]\n", '["r1"]\n']


def test_the_progress_text_joins_what_parallel_tasks_say() -> None:
    assert progress_text(None) == progress_text({"done": 1}) == ""
    assert progress_text({"text": "3/9"}) == "3/9"
    tasks = {"run": {"text": "3/9"}, "lint": {"done": 1}, "e2e": {"text": "1/2"}}
    assert progress_text({"tasks": tasks}) == "3/9 | 1/2"
