"""Tests for the single-command `dop-burst` CLI."""

from __future__ import annotations

import json
from pathlib import Path

from typer.testing import CliRunner

from dop_burst.cli import app

runner = CliRunner()


def test_version_and_status_and_cost_json(tmp_path: Path, monkeypatch: object) -> None:
    import pytest

    mp = monkeypatch
    assert isinstance(mp, pytest.MonkeyPatch)
    mp.setenv("DOP_BURST_CACHE_DIR", str(tmp_path / "cache"))

    res_ver = runner.invoke(app, ["--version"])
    assert res_ver.exit_code == 0
    assert "dop-burst" in res_ver.stdout

    res_status = runner.invoke(app, ["--status", "--json"])
    assert res_status.exit_code == 0
    assert json.loads(res_status.stdout) == {"runs": []}

    res_cost = runner.invoke(app, ["--cost", "--json"])
    assert res_cost.exit_code == 0
    cost_data = json.loads(res_cost.stdout)
    assert "targets" in cost_data
    assert isinstance(cost_data["targets"], dict)


def test_unknown_flag_before_separator_fails_cleanly() -> None:
    res = runner.invoke(app, ["--definitely-not-a-flag"])
    assert res.exit_code == 2


def test_dry_run_passes_command_flags_after_separator(tmp_path: Path, monkeypatch: object) -> None:
    import pytest

    mp = monkeypatch
    assert isinstance(mp, pytest.MonkeyPatch)
    mp.setenv("DOP_BURST_CACHE_DIR", str(tmp_path / "cache"))

    res = runner.invoke(app, ["--local", "--dry-run", "--json", "--", "pytest", "-q", "-k", "foo"])
    assert res.exit_code == 0
    data = json.loads(res.stdout)
    assert data["place"] == "local"
