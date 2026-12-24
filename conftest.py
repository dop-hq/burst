"""Hermetic autouse fixtures keeping tests isolated from host policy and cache state."""

from __future__ import annotations

from pathlib import Path

import pytest

import dop_burst.policy


@pytest.fixture(autouse=True)
def _no_user_policy(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Prevent tests from reading host policy.yaml files under ~/.config/dop*."""
    missing: Path = tmp_path_factory.mktemp("no-user-policy") / "policy.yaml"
    monkeypatch.setattr(dop_burst.policy, "DEFAULT_DOP_POLICY_PATH", missing)
    monkeypatch.setattr(dop_burst.policy, "FALLBACK_DOPFLOW_POLICY_PATH", missing)
    monkeypatch.delenv("DOP_POLICY", raising=False)


@pytest.fixture(autouse=True)
def _isolated_cache_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Isolate ~/.cache/dop/burst per test so tests never read or pollute host spend ledgers."""
    cache: Path = tmp_path_factory.mktemp("dop-burst-cache")
    monkeypatch.setenv("DOP_BURST_CACHE_DIR", str(cache))


@pytest.fixture(autouse=True)
def _no_outer_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unset the run id and group a surrounding `dop-burst` call exports."""
    monkeypatch.delenv("DOP_BURST_RUN_ID", raising=False)
    monkeypatch.delenv("DOP_BURST_GROUP", raising=False)
