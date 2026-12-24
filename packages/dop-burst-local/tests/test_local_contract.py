"""Run the full dop-burst contract test kit against IsolatedDirBackend."""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

import pytest

from dop_burst.bundle import create_workspace_bundle
from dop_burst.policy import BurstPolicy, BurstRoute, TargetPolicy
from dop_burst.protocols import BurstJobRequest, TaskSpec
from dop_burst.runner import execute_burst
from dop_burst.testing import BACKEND_CONTRACT_CHECKS
from dop_burst_local.backend import IsolatedDirBackend


@pytest.mark.parametrize(
    "name,check_fn", BACKEND_CONTRACT_CHECKS, ids=[n for n, _ in BACKEND_CONTRACT_CHECKS]
)
def test_isolated_backend_contract(name: str, check_fn: object, tmp_path: Path) -> None:
    backend = IsolatedDirBackend()
    assert callable(check_fn)
    check_fn(backend, {}, tmp_path)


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
