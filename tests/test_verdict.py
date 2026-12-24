"""A remote verdict needs proof of the tested tree and an exit line of this run."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from dop_burst.policy import BurstPolicy, BurstRoute, CostLimits, TargetPolicy
from dop_burst.protocols import (
    REMOTE_FAILED_EXIT,
    BurstHandle,
    BurstPoll,
    TaskOutcome,
)
from dop_burst.runner import execute_burst
from dop_burst.slots import read_finished_runs
from dop_burst.testing import FakeBurstBackend
from dop_burst.wrapper import format_exit_line, parse_exit_line
from dop_burst_local.backend import IsolatedDirBackend


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "f.txt").write_text("x\n", encoding="utf-8")
    for args in (["init", "-q"], ["add", "."], ["commit", "-qm", "init"]):
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=repo, check=True
        )
    return repo


def _run(
    tmp_path: Path,
    backend: FakeBurstBackend,
    *,
    cmd: tuple[str, ...] = ("pytest",),
    **kwargs: Any,
) -> int:
    repo = tmp_path / "repo"
    if not repo.is_dir():
        _repo(tmp_path)
    policy = BurstPolicy(
        targets={"box": TargetPolicy(backend="fake", limits=CostLimits(day_usd=5.0))},
        routes={"default": BurstRoute(mode="always", prefer=["box"])},
    )
    code, _ = execute_burst(
        cmd=list(cmd),
        cwd=repo,
        policy=policy,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: backend,
        poll_interval_seconds=0.02,
        quiet=True,
        write_err=lambda _: None,
        **kwargs,
    )
    return code


@pytest.mark.parametrize("tree", [None, ""], ids=["missing", "empty"])
@pytest.mark.parametrize("exit_code", [0, 1])
def test_a_run_without_a_tree_gives_no_verdict(
    tmp_path: Path, tree: str | None, exit_code: int
) -> None:
    class NoTree(FakeBurstBackend):
        def fetch_artifacts(
            self, handle: BurstHandle, dest_dir: Path, target_config: Mapping[str, Any]
        ) -> None:
            super().fetch_artifacts(handle, dest_dir, target_config)
            if tree is None:
                (dest_dir / "tree.txt").unlink()
            else:
                (dest_dir / "tree.txt").write_text(tree, encoding="utf-8")

    assert _run(tmp_path, NoTree(exit_code=exit_code)) == REMOTE_FAILED_EXIT
    [done] = read_finished_runs(tmp_path / "cache")
    assert "tree.txt" in done.error


def test_a_failed_artifact_download_gives_no_verdict(tmp_path: Path) -> None:
    class Broken(FakeBurstBackend):
        def fetch_artifacts(
            self, handle: BurstHandle, dest_dir: Path, target_config: Mapping[str, Any]
        ) -> None:
            raise OSError("download failed")

    assert _run(tmp_path, Broken()) == REMOTE_FAILED_EXIT


def test_an_exit_line_counts_only_with_the_run_id() -> None:
    line = format_exit_line(3, ["sleep"], "run-1")

    assert parse_exit_line(line, "run-1") == 3
    assert parse_exit_line(line, "run-2") is None
    assert parse_exit_line(format_exit_line(0, [], ""), "") is None
    assert parse_exit_line("burst: exit=0 (body ended, 0 processes left)", "run-1") is None


class _Hanging(FakeBurstBackend):
    """Prints `text` in pieces and then stays open for a few polls."""

    def __init__(self, text: str, *, done_after: int = 15) -> None:
        super().__init__(exit_code=5)
        self.text = text
        self.done_after = done_after
        self.ticks = 0

    def poll(
        self, handle: BurstHandle, cursor: Mapping[str, int], target_config: Mapping[str, Any]
    ) -> BurstPoll:
        self.ticks += 1
        text = self.text.replace("RUN", handle.run_id)
        offset = cursor.get("run", 0)
        done = self.ticks >= self.done_after
        return BurstPoll(
            done=done,
            tasks={"run": TaskOutcome(key="run", done=done)},
            log_chunks={"run": text[offset : offset + 20]},
            cursor={"run": offset + 20},
        )


@pytest.mark.parametrize(
    "line",
    [
        "burst: exit=0 (body ended, 0 processes left)\n",
        "burst: exit=0 run=20000101-000000-abcdef (body ended, 0 processes left)\n",
    ],
    ids=["unmarked", "another-run"],
)
def test_a_foreign_exit_line_starts_no_watchdog(tmp_path: Path, line: str) -> None:
    backend = _Hanging(line)

    assert _run(tmp_path, backend, watchdog_grace_seconds=0.05) == 5
    assert backend.cancelled_handles == []


def test_an_exit_line_split_across_polls_starts_the_watchdog(tmp_path: Path) -> None:
    backend = _Hanging(
        "burst: exit=5 run=RUN (body ended, 0 processes left)\n", done_after=1000
    )

    assert _run(tmp_path, backend, watchdog_grace_seconds=0.05) == 5
    assert len(backend.cancelled_handles) == 1


_NESTING_COMMAND = """
import subprocess, sys, time

inner = [sys.executable, "-c", "from dop_burst.cli import main; main()"]
subprocess.run([*inner, "--always", "--target", "box", "--", "true"], check=True)
time.sleep(1.5)  # many grace periods of the outer watchdog
print("still working", flush=True)
sys.exit(7)
"""


def test_a_nested_run_does_not_end_the_run_around_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Recording(IsolatedDirBackend):
        cancelled = False

        def cancel(self, handle: BurstHandle, target_config: Mapping[str, Any]) -> None:
            self.cancelled = True
            super().cancel(handle, target_config)

    policy = tmp_path / "policy.yaml"
    policy.write_text(
        "burst:\n  targets:\n    box:\n      backend: isolated\n"
        "      limits:\n        day_usd: 5\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DOP_POLICY", str(policy))
    script = tmp_path / "nesting.py"
    script.write_text(_NESTING_COMMAND, encoding="utf-8")
    backend = Recording()
    out = tmp_path / "out"

    code = _run(
        tmp_path,
        backend,
        cmd=(sys.executable, str(script)),
        watchdog_grace_seconds=0.2,
        artifacts_out=out,
    )

    log = (out / "log.txt").read_text(encoding="utf-8")
    assert code == 7, log
    assert not backend.cancelled
    # The nested run's exit line reached the log, ahead of the rest of the command's output.
    assert -1 < log.find("burst: exit=0 run=") < log.find("still working")


def test_files_of_an_earlier_run_do_not_influence_the_verdict(tmp_path: Path) -> None:
    out = tmp_path / "out"
    assert _run(tmp_path, FakeBurstBackend(), artifacts_out=out) == 0
    (out / "keep.txt").write_text("mine\n", encoding="utf-8")

    class Broken(FakeBurstBackend):
        def fetch_artifacts(
            self, handle: BurstHandle, dest_dir: Path, target_config: Mapping[str, Any]
        ) -> None:
            assert dest_dir != out
            raise OSError("download failed")

    code = _run(tmp_path, Broken(exit_code=1), cmd=("other",), artifacts_out=out)

    assert code == REMOTE_FAILED_EXIT
    assert not (out / "run.json").exists()
    assert not (out / "tree.txt").exists()
    assert (out / "keep.txt").is_file()


def test_the_same_call_twice_with_one_artifacts_dir_stays_green(tmp_path: Path) -> None:
    out = tmp_path / "out"
    backend = FakeBurstBackend(log_lines=["hello\n"])

    assert _run(tmp_path, backend, artifacts_out=out) == 0
    first = (out / "log.txt").read_text(encoding="utf-8")
    assert _run(tmp_path, backend, artifacts_out=out) == 0

    assert len(backend.started_requests) == 1
    assert json.loads((out / "run.json").read_text(encoding="utf-8"))["exit_code"] == 0
    assert (out / "log.txt").read_text(encoding="utf-8") == first
