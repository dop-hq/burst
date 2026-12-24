"""A remote run that ran on paid hardware is charged even when it gives no verdict."""

from __future__ import annotations

import subprocess
from pathlib import Path

from dop_burst.cost import read_cost_entries
from dop_burst.plugin import PROGRESS_PREFIX
from dop_burst.policy import BurstPolicy, BurstRoute, TargetPolicy
from dop_burst.protocols import CANCELLED_EXIT, REMOTE_FAILED_EXIT, BurstHandle, BurstJobRequest
from dop_burst.runner import execute_burst
from dop_burst.slots import read_finished_runs, write_cancel_mark
from dop_burst.testing import FakeBurstBackend


class _CancelledAtStart(FakeBurstBackend):
    def __init__(self, cache: Path) -> None:
        super().__init__()
        self.cache = cache

    def start(self, req: BurstJobRequest) -> BurstHandle:
        handle = super().start(req)
        write_cancel_mark(self.cache, handle.run_id, reason="stop")
        return handle


def _run(tmp_path: Path, backend: FakeBurstBackend) -> int:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "f.txt").write_text("x\n", encoding="utf-8")
    for args in (["init", "-q"], ["add", "."], ["commit", "-qm", "init"]):
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=repo, check=True
        )
    policy = BurstPolicy(
        targets={"box": TargetPolicy(backend="fake")},
        routes={"default": BurstRoute(mode="always", prefer=["box"])},
    )
    code, _ = execute_burst(
        cmd=["true"],
        cwd=repo,
        policy=policy,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: backend,
        write_err=lambda _: None,
        write_out=lambda _: None,
    )
    return code


def _assert_charged(tmp_path: Path, code: int) -> None:
    cache = tmp_path / "cache"
    [entry] = read_cost_entries(cache)
    assert entry.exit_code == code
    assert entry.cost_usd > 0
    [finished] = read_finished_runs(cache)
    assert finished.cost_usd == entry.cost_usd


def test_cancelled_remote_run_is_charged(tmp_path: Path) -> None:
    code = _run(tmp_path, _CancelledAtStart(tmp_path / "cache"))

    assert code == CANCELLED_EXIT
    _assert_charged(tmp_path, code)


def test_history_holds_what_a_comparison_needs(tmp_path: Path) -> None:
    progress = PROGRESS_PREFIX + '{"parts":{"vitest":{"total":3}}}\n'

    _run(tmp_path, FakeBurstBackend(log_lines=[progress]))

    [finished] = read_finished_runs(tmp_path / "cache")
    assert len(finished.tree) == 40
    assert finished.cpus and finished.memory_gib
    assert finished.command_seconds == 1.25
    assert finished.progress == {"parts": {"vitest": {"total": 3}}}


def test_tree_mismatch_is_charged(tmp_path: Path) -> None:
    code = _run(tmp_path, FakeBurstBackend(override_tree="0" * 40))

    assert code == REMOTE_FAILED_EXIT
    _assert_charged(tmp_path, code)
