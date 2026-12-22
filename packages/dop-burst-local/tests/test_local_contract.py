"""Run the full dop-burst contract test kit against IsolatedDirBackend."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from dop_burst.policy import BurstPolicy, BurstRoute, TargetPolicy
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
