"""Tests for the single-command `dop-burst` CLI."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

import dop_burst.policy
from dop_burst.cli import app
from dop_burst.policy import BurstPolicy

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


def _fake_gcloud(tmp_path: Path, mp: pytest.MonkeyPatch) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gcloud = bin_dir / "gcloud"
    gcloud.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    gcloud.chmod(0o755)
    mp.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")


def test_setup_leaves_the_fallback_policy_in_force(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_gcloud(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    preferred = tmp_path / "home" / ".config" / "dop" / "policy.yaml"
    fallback = tmp_path / "home" / ".config" / "dopflow" / "policy.yaml"
    fallback.parent.mkdir(parents=True)
    text = (
        "burst:\n  targets:\n    mine:\n      backend: gcp\n"
        "      options: {project: my-project}\n"
    )
    fallback.write_text(text, encoding="utf-8")
    monkeypatch.setattr(dop_burst.policy, "DEFAULT_DOP_POLICY_PATH", preferred)
    monkeypatch.setattr(dop_burst.policy, "FALLBACK_DOPFLOW_POLICY_PATH", fallback)

    res = runner.invoke(app, ["--setup"])

    assert res.exit_code == 0, res.output
    assert not preferred.exists()
    assert fallback.read_text(encoding="utf-8") == text
    snippet = BurstPolicy.model_validate(yaml.safe_load(res.stdout)["burst"])
    target = snippet.targets["gcp-ultra"]
    assert target.allowed_origins == ["github.com/<owner>/<repo>"]
    assert target.options["project"] == "my-project"


@pytest.mark.parametrize("action", ["--setup", "--sync-image"])
def test_setup_without_a_policy_says_what_to_create(action: str) -> None:
    res = runner.invoke(app, [action])

    assert res.exit_code == 2
    assert "no policy file" in res.stderr
    assert "allowed_origins" in res.stderr
    assert "None" not in res.stderr


def test_setup_names_the_policy_that_lacks_the_target(tmp_path: Path) -> None:
    policy = tmp_path / "policy.yaml"
    policy.write_text("burst: {}\n", encoding="utf-8")

    res = runner.invoke(app, ["--setup", "--policy", str(policy)])

    assert res.exit_code == 2
    assert "no targets" in res.stderr
    assert str(policy) in res.stderr.replace("\n", "")
