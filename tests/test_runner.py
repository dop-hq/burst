"""Tests for runner routing (`when-busy`, `under_minutes`), watchdog, resume, and tree checks."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from dop_burst.policy import BurstPolicy, BurstRoute, CostLimits, TargetPolicy
from dop_burst.protocols import (
    REMOTE_FAILED_EXIT,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskOutcome,
    TaskSpec,
)
from dop_burst.runner import decide_route, execute_burst
from dop_burst.slots import (
    ActiveRun,
    list_active_runs,
    read_finished_runs,
    record_wall_seconds,
    register_active_run,
)
from dop_burst.testing import FakeBurstBackend
from dop_burst.wrapper import format_exit_line


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.email", "test@local"], cwd=str(repo), check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), check=True)


def _policy(mode: str = "when-busy") -> BurstPolicy:
    return BurstPolicy(
        under_minutes=3.0,
        local_workers=2,
        default_route="default",
        targets={
            "gcp-ultra": TargetPolicy(
                backend="fake",
                cpus=4,
                memory_gib=8,
                limits=CostLimits(day_usd=3.0, week_usd=10.0, month_usd=35.0),
            )
        },
        routes={"default": BurstRoute(mode=mode, prefer=["gcp-ultra"])},  # type: ignore[arg-type]
    )


def test_when_busy_stays_local_when_free_and_bursts_when_full(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    fake = FakeBurstBackend()
    pol = _policy("when-busy")

    d1 = decide_route(
        policy=pol,
        cmd=["pytest"],
        repo_id="r1",
        cache_dir=cache,
        backend_loader=lambda _: fake,
    )
    assert d1.place == "local"
    assert "workers free" in d1.reason

    # Occupy all 2 local slots with another live PID (use parent pid != current pid)
    other_pid = os.getppid()
    register_active_run(
        cache,
        ActiveRun(
            run_id="busy-1",
            pid=other_pid,
            mode="local",
            cmd=["pytest"],
            cwd=str(tmp_path),
            started_at=time.time(),
            workers=2,
        ),
    )
    d2 = decide_route(
        policy=pol,
        cmd=["pytest"],
        repo_id="r1",
        cache_dir=cache,
        backend_loader=lambda _: fake,
    )
    assert d2.place == "remote"
    assert d2.target_name == "gcp-ultra"


def test_under_minutes_keeps_fast_commands_local(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    record_wall_seconds(cache, "r1", ["pytest", "tests/test_fast.py"], "local", 12.0)
    fake = FakeBurstBackend()
    d = decide_route(
        policy=_policy("when-busy"),
        cmd=["pytest", "tests/test_fast.py"],
        repo_id="r1",
        cache_dir=cache,
        backend_loader=lambda _: fake,
    )
    assert d.place == "local"
    assert "under_minutes" in d.reason


def test_execute_burst_watchdog_cancels_hung_task(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    fake = FakeBurstBackend(exit_code=0, hang_after_exit_line=True)
    code, decision = execute_burst(
        cmd=[sys.executable, "-c", "print('hi')"],
        cwd=repo,
        policy=_policy("always"),
        poll_interval_seconds=0.05,
        watchdog_grace_seconds=0.15,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: fake,
        quiet=True,
    )
    assert decision.place == "remote"
    assert code == 0
    assert len(fake.cancelled_handles) == 1


def test_execute_burst_propagates_red_exit_code_and_tree_mismatch(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)

    red_fake = FakeBurstBackend(exit_code=7, measured_cost_usd=0.002)
    code, _ = execute_burst(
        cmd=["pytest"],
        cwd=repo,
        policy=_policy("always"),
        poll_interval_seconds=0.01,
        cache_dir=tmp_path / "cache1",
        backend_loader=lambda _: red_fake,
        quiet=True,
    )
    assert code == 7

    bad_tree_fake = FakeBurstBackend(exit_code=0, override_tree="f" * 40)
    code2, _ = execute_burst(
        cmd=["pytest"],
        cwd=repo,
        policy=_policy("always"),
        poll_interval_seconds=0.01,
        cache_dir=tmp_path / "cache2",
        backend_loader=lambda _: bad_tree_fake,
        quiet=True,
    )
    assert code2 == REMOTE_FAILED_EXIT


def test_failed_remote_launch_is_visible_while_starting_and_recorded(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    cache = tmp_path / "cache"
    seen: list[ActiveRun] = []

    class BrokenStart(FakeBurstBackend):
        def start(self, req: BurstJobRequest) -> BurstHandle:
            seen.extend(list_active_runs(cache))
            raise RuntimeError("HTTP 400: 16 CPUs exceed the limit")

    code, _ = execute_burst(
        cmd=["pytest"],
        cwd=repo,
        policy=_policy("always"),
        cache_dir=cache,
        backend_loader=lambda _: BrokenStart(),
        quiet=True,
    )

    assert code == REMOTE_FAILED_EXIT
    assert [(r.mode, r.phase) for r in seen] == [("remote", "launching")]
    assert list_active_runs(cache) == []
    (done,) = read_finished_runs(cache)
    assert done.exit_code == REMOTE_FAILED_EXIT
    assert done.run_id == seen[0].run_id
    assert "16 CPUs exceed the limit" in done.error


def test_caller_forced_local_names_the_caller_not_the_policy(tmp_path: Path) -> None:
    def reason(policy: BurstPolicy, forced: bool) -> str:
        return decide_route(
            policy=policy,
            cmd=["pytest"],
            repo_id="r1",
            cache_dir=tmp_path,
            mode_override="never" if forced else None,
        ).reason

    assert reason(_policy("always"), True) == "caller asked for local"
    assert reason(_policy("never"), False) == "mode=never"


def test_parallel_tasks_report_progress_apart_and_the_kept_log_has_none(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    cache = tmp_path / "cache"
    art = tmp_path / "art"
    line = 'burst: progress={"done":%d}\n'
    seen: list[dict[str, Any] | None] = []

    class TwoTasks(FakeBurstBackend):
        def poll(self, handle: Any, cursor: Any, target_config: Any) -> BurstPoll:
            poll = super().poll(handle, cursor, target_config)
            chunks = {"run": line % 1, "e2e": line % 2}
            return poll.model_copy(update={"log_chunks": chunks})

        def fetch_artifacts(self, handle: Any, dest_dir: Path, target_config: Any) -> None:
            seen.extend(r.progress for r in list_active_runs(cache))
            super().fetch_artifacts(handle, dest_dir, target_config)
            (dest_dir / "log.txt").write_text(f"a\n{line % 1}b\n", encoding="utf-8")

    execute_burst(
        cmd=["pytest"],
        cwd=repo,
        policy=_policy("always"),
        extra_tasks=[TaskSpec(key="e2e", cmd=["pytest"], cpus=2)],
        poll_interval_seconds=0.01,
        cache_dir=cache,
        artifacts_out=art,
        backend_loader=lambda _: TwoTasks(),
        quiet=True,
    )

    assert seen == [{"tasks": {"run": {"done": 1}, "e2e": {"done": 2}}}]
    assert (art / "log.txt").read_text(encoding="utf-8") == "a\nb\n"


class _TwoTaskBackend(FakeBurstBackend):
    """`e2e` prints its exit line at once, `run` works on; both turn done only together."""

    def __init__(self, *, run_code: int | None) -> None:
        super().__init__()
        self.run_code = run_code
        self.first_poll = 0.0
        self.tree = ""

    def start(self, req: BurstJobRequest) -> BurstHandle:
        self.tree = req.bundle.expected_tree
        return super().start(req)

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        now = time.monotonic()
        self.first_poll = self.first_poll or now
        done = now - self.first_poll > 0.6
        first = not cursor
        return BurstPoll(
            done=done,
            tasks={k: TaskOutcome(key=k, done=done) for k in ("run", "e2e")},
            log_chunks={"e2e": format_exit_line(0, [], handle.run_id) + "\n"} if first else {},
            cursor={"e2e": 1},
        )

    def fetch_artifacts(
        self, handle: BurstHandle, dest_dir: Path, target_config: Mapping[str, Any]
    ) -> None:
        for folder, code in ((dest_dir, self.run_code), (dest_dir / "task-e2e", 0)):
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "tree.txt").write_text(self.tree, encoding="utf-8")
            if code is not None:
                (folder / "run.json").write_text(json.dumps({"exit_code": code}))


@pytest.mark.parametrize(("run_code", "expected"), [(0, 0), (None, 78)])
def test_a_short_task_does_not_end_the_longer_one(
    tmp_path: Path, run_code: int | None, expected: int
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    backend = _TwoTaskBackend(run_code=run_code)
    errors: list[str] = []
    code, _ = execute_burst(
        cmd=["pytest"],
        cwd=repo,
        policy=_policy("always"),
        cache_dir=tmp_path / "cache",
        extra_tasks=[TaskSpec(key="e2e", cmd=["true"])],
        backend_loader=lambda _: backend,
        poll_interval_seconds=0.05,
        watchdog_grace_seconds=0.15,
        quiet=True,
        write_err=errors.append,
    )
    assert code == expected
    assert backend.cancelled_handles == []
    assert ("task run: ended without an exit code" in "".join(errors)) is (expected == 78)


@pytest.mark.parametrize(("ignore_slots", "granted"), [(False, "2 2"), (True, "unset unset")])
def test_local_command_learns_the_granted_workers(
    tmp_path: Path, ignore_slots: bool, granted: str
) -> None:
    cache = tmp_path / "cache"
    script = "import os; print(os.environ.get('DOP_BURST_WORKERS', 'unset'))"
    cmd = [sys.executable, "-c", script]
    # Three workers are asked for, and the budget grants two.
    code, _ = execute_burst(
        cmd=cmd,
        extra_tasks=[TaskSpec(key="e2e", cmd=cmd)],
        cwd=tmp_path,
        policy=BurstPolicy(local_workers=2),
        mode_override="never",
        workers_needed=3,
        ignore_slots=ignore_slots,
        # An inherited value, as inside another run, never passes for a grant.
        env={**os.environ, "DOP_BURST_WORKERS": "9"},
        cache_dir=cache,
        artifacts_out=tmp_path / "out",
        write_err=lambda _: None,
        quiet=True,
    )
    assert code == 0
    log = (tmp_path / "out" / "log.txt").read_text(encoding="utf-8")
    assert " ".join(line for line in log.splitlines() if not line.startswith("──")) == granted
