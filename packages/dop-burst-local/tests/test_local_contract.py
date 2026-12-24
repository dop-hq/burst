"""Run the full dop-burst contract test kit against IsolatedDirBackend."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

import dop_burst_local.backend
from dop_burst.bundle import create_workspace_bundle
from dop_burst.policy import BurstPolicy, BurstRoute, TargetPolicy
from dop_burst.protocols import BurstHandle, BurstJobRequest, TaskSpec
from dop_burst.runner import execute_burst
from dop_burst.testing import BACKEND_CONTRACT_CHECKS
from dop_burst.testing.backend_contract import check_cancel, check_orphan_process_cleanup
from dop_burst.wrapper import ARTIFACTS_ENV, build_wrapper_script, find_marked_pids
from dop_burst_local.backend import IsolatedDirBackend


@pytest.mark.parametrize(
    "name,check_fn", BACKEND_CONTRACT_CHECKS, ids=[n for n, _ in BACKEND_CONTRACT_CHECKS]
)
def test_isolated_backend_contract(name: str, check_fn: object, tmp_path: Path) -> None:
    backend = IsolatedDirBackend()
    assert callable(check_fn)
    check_fn(backend, {}, tmp_path)


def test_the_orphan_check_fails_a_runner_that_leaves_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = build_wrapper_script()
    monkeypatch.setattr(
        dop_burst_local.backend,
        "build_wrapper_script",
        lambda: f"{script}\ndef cleanup_marked(mark, grace=2.0):\n    return []\n",
    )

    with pytest.raises(AssertionError, match="2 of 2 processes .* still running"):
        check_orphan_process_cleanup(IsolatedDirBackend(), {}, tmp_path)


def test_the_cancel_check_fails_a_runner_whose_command_keeps_writing(tmp_path: Path) -> None:
    left_running: list[int] = []

    class _KillsOnlyTheWrapper(IsolatedDirBackend):
        def cancel(self, handle: BurstHandle, target_config: Mapping[str, Any]) -> None:
            # the wrapper names its artifacts directory to the command only
            artifacts = str(Path(str(handle.meta["exec_dir"])) / "artifacts")
            left_running.extend(pid for pid, _ in find_marked_pids(artifacts, ARTIFACTS_ENV))
            os.kill(int(handle.meta["pid"]), signal.SIGKILL)

    try:
        with pytest.raises(AssertionError, match="still writes after cancel"):
            check_cancel(_KillsOnlyTheWrapper(), {}, tmp_path)
        assert left_running
    finally:
        for pid in left_running:
            os.kill(pid, signal.SIGKILL)


def test_a_failing_prepare_command_is_no_verdict(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@local"]
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "init"]):
        subprocess.run([*git, *args], cwd=repo, check=True)
    policy = BurstPolicy(
        targets={
            "iso": TargetPolicy(backend="isolated", options={"prepare_cmd": ["/no/such/command"]})
        },
        routes={"default": BurstRoute(mode="always", prefer=["iso"])},
    )
    code, _ = execute_burst(
        cmd=["true"],
        cwd=repo,
        policy=policy,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: IsolatedDirBackend(),
        quiet=True,
    )
    assert code == 78


def test_cancel_ends_a_process_the_command_detached(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@local"]
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "init"]):
        subprocess.run([*git, *args], cwd=repo, check=True)
    pid_file = tmp_path / "pid"
    detach = (
        "import pathlib, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],"
        " start_new_session=True)\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(child.pid))\n"
        "time.sleep(60)\n"
    )
    backend = IsolatedDirBackend()
    handle = backend.start(
        BurstJobRequest(
            run_id="detached",
            title="detached",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=[sys.executable, "-c", detach])],
        )
    )
    deadline = time.monotonic() + 20.0
    while not (pid_file.is_file() and pid_file.read_text()) and time.monotonic() < deadline:
        time.sleep(0.05)

    backend.cancel(handle, {})

    stat = Path(f"/proc/{pid_file.read_text()}/stat")
    assert not stat.exists() or stat.read_text().rsplit(")", 1)[1].split()[0] == "Z"


def test_the_watchdog_ends_a_task_whose_output_an_unmarked_process_holds(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@local"]
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "init"]):
        subprocess.run([*git, *args], cwd=repo, check=True)
    pid_file = tmp_path / "pid"
    # an empty environment drops the mark, so the clean-up cannot find the process
    command = (
        "import subprocess, sys; "
        "p = subprocess.Popen(['/bin/sleep', '30'], env={}, start_new_session=True); "
        f"open({str(pid_file)!r}, 'w').write(str(p.pid)); "
        "print('body'); sys.exit(3)"
    )
    policy = BurstPolicy(
        targets={"iso": TargetPolicy(backend="isolated")},
        routes={"default": BurstRoute(mode="always", prefer=["iso"])},
    )
    try:
        code, _ = execute_burst(
            cmd=[sys.executable, "-c", command],
            cwd=repo,
            policy=policy,
            cache_dir=tmp_path / "cache",
            backend_loader=lambda _: IsolatedDirBackend(),
            poll_interval_seconds=0.05,
            watchdog_grace_seconds=0.3,
        )
    finally:
        if pid_file.is_file():
            os.kill(int(pid_file.read_text()), signal.SIGKILL)

    assert code == 3
    printed = capsys.readouterr()
    assert "watchdog cancelling" in printed.err
    assert printed.out.index("body") < printed.out.index("burst: exit=3 run=")
