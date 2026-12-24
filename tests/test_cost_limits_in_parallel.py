"""Parallel runs stay within the cost limits, and a run that loses its free slot routes again."""

from __future__ import annotations

import multiprocessing
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from dop_burst.policy import BurstPolicy, BurstRoute, CostLimits, TargetPolicy
from dop_burst.protocols import BurstHandle, BurstPoll, TaskSpec
from dop_burst.runner import execute_burst
from dop_burst.slots import SlotGrant, acquire_local_slots
from dop_burst.testing import FakeBurstBackend

RUNS = 5


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    git = ["git", "-c", "user.name=test", "-c", "user.email=test@local"]
    subprocess.run([*git, "init", "-q", "-b", "main"], cwd=repo, check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run([*git, "add", "-A"], cwd=repo, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "init"], cwd=repo, check=True)


def _policy(mode: str, *, day_usd: float) -> BurstPolicy:
    return BurstPolicy(
        under_minutes=0.0,
        local_workers=1,
        targets={
            "gcp": TargetPolicy(
                backend="fake",
                cpus=4,
                memory_gib=8,
                limits=CostLimits(day_usd=day_usd, week_usd=100.0, month_usd=100.0),
            )
        },
        routes={"default": BurstRoute(mode=mode, prefer=["gcp"])},  # type: ignore[arg-type]
    )


class _HeldBackend(FakeBurstBackend):
    """All runs price their tasks at once; a started run stays in flight until released."""

    def __init__(self, barrier: Any, release: Path) -> None:
        super().__init__()
        self._barrier: Any = barrier
        self._release = release

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        if self._barrier is not None:
            barrier, self._barrier = self._barrier, None
            barrier.wait(timeout=30)
        return super().estimate_cost_usd(tasks, expected_seconds, target_config)

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        if not self._release.exists():
            return BurstPoll(done=False, cursor=dict(cursor))
        return super().poll(handle, cursor, target_config)


def _lane(index: int, base: Path, barrier: Any, placed: Any) -> None:
    backend = _HeldBackend(barrier, base / "release")

    def _err(line: str) -> None:
        if " -> " in line:
            placed.put("remote" if " -> gcp " in line else "local")
            time.sleep(0.5)  # every lane has decided before any of them goes on

    execute_burst(
        cmd=[sys.executable, "-c", f"print({index})"],
        cwd=base / "repo",
        # One run at ~$0.029 estimated: two fit, five do not.
        policy=_policy("always", day_usd=0.07),
        cache_dir=base / "cache",
        backend_loader=lambda _: backend,
        poll_interval_seconds=0.05,
        fresh=True,
        quiet=True,
        write_err=_err,
    )


def test_of_parallel_runs_only_those_within_the_limit_start_remotely(tmp_path: Path) -> None:
    _init_repo(tmp_path / "repo")
    ctx = multiprocessing.get_context("fork")
    barrier = ctx.Barrier(RUNS)
    placed = ctx.Queue()
    lanes = [ctx.Process(target=_lane, args=(i, tmp_path, barrier, placed)) for i in range(RUNS)]
    for lane in lanes:
        lane.start()
    try:
        places = [placed.get(timeout=60) for _ in lanes]
    finally:
        (tmp_path / "release").touch()
        for lane in lanes:
            lane.join(timeout=60)
            lane.kill()

    assert sorted(places) == ["local"] * 3 + ["remote"] * 2


def _run_after_losing_the_slot(tmp_path: Path, *, day_usd: float) -> tuple[int, str, list[str]]:
    """Run `when-busy` with the only slot taken between the route decision and the wait."""
    repo = tmp_path / "repo"
    _init_repo(repo)
    cache = tmp_path / "cache"
    held: list[SlotGrant] = []
    lines: list[str] = []

    def _err(line: str) -> None:
        lines.append(line)
        if "workers free" in line and not held:
            held.append(
                acquire_local_slots(cache, run_id="other", label="other", budget=1, need=1)
            )
        elif "waiting for" in line:
            held[0].release()

    code, decision = execute_burst(
        cmd=[sys.executable, "-c", "print('hi')"],
        cwd=repo,
        policy=_policy("when-busy", day_usd=day_usd),
        cache_dir=cache,
        backend_loader=lambda _: FakeBurstBackend(),
        poll_interval_seconds=0.05,
        slot_poll_seconds=0.05,
        wait_timeout_seconds=10.0,
        quiet=True,
        write_err=_err,
    )
    for grant in held:
        grant.release()
    return code, decision.place, lines


def test_a_run_that_loses_its_free_slot_routes_again(tmp_path: Path) -> None:
    code, place, lines = _run_after_losing_the_slot(tmp_path, day_usd=5.0)

    assert (code, place) == (0, "remote")
    assert sum(" -> " in line for line in lines) == 2
    assert not any("waiting for" in line for line in lines)


def test_a_run_no_target_takes_after_losing_its_slot_waits_for_one(tmp_path: Path) -> None:
    code, place, lines = _run_after_losing_the_slot(tmp_path, day_usd=0.001)

    assert (code, place) == (0, "local")
    assert sum("waiting for" in line for line in lines) == 1
