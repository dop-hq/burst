"""burst's own errors end apart from a red command: `127`, `2` and `78`."""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from dop_burst.cli import app
from dop_burst.cost import CostEntry, record_cost, summarize_costs
from dop_burst.policy import BurstPolicy, TargetPolicy
from dop_burst.runner import execute_burst
from dop_burst.slots import read_finished_runs
from dop_burst.wrapper import run_wrapped_task


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "README").write_text("x\n", encoding="utf-8")
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "init"]):
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            cwd=repo,
            check=True,
        )
    return repo


def _not_executable(tmp_path: Path) -> str:
    script = tmp_path / "plain.sh"
    script.write_text("echo hi\n", encoding="utf-8")
    script.chmod(0o644)
    return str(script)


@pytest.mark.parametrize(("name", "code"), [("missing", 127), ("not-executable", 126)])
def test_local_command_that_cannot_start(tmp_path: Path, name: str, code: int) -> None:
    cmd = "no-such-command-dop" if name == "missing" else _not_executable(tmp_path)
    cache = tmp_path / "cache"
    errors: list[str] = []
    rc, _ = execute_burst(
        cmd=[cmd],
        cwd=_repo(tmp_path),
        policy=BurstPolicy(),
        mode_override="never",
        cache_dir=cache,
        write_err=errors.append,
    )
    assert rc == code
    assert cmd in "".join(errors)
    assert [r.exit_code for r in read_finished_runs(cache)] == [code]


@pytest.mark.parametrize("subdir", ["", "sub"])
def test_isolated_command_not_found(tmp_path: Path, subdir: str) -> None:
    repo = _repo(tmp_path)
    (repo / "sub").mkdir()
    (repo / "sub" / "file").write_text("x\n", encoding="utf-8")
    policy = BurstPolicy(targets={"iso": TargetPolicy(backend="isolated")})
    rc, decision = execute_burst(
        cmd=["no-such-command-dop"],
        cwd=repo / subdir,
        policy=policy,
        mode_override="always",
        poll_interval_seconds=0.05,
        cache_dir=tmp_path / "cache",
    )
    assert decision.place == "remote"
    assert rc == 127


@pytest.mark.parametrize("mode", ["never", "always"])
def test_command_burst_cannot_start_for_its_own_reasons_exits_78(
    tmp_path: Path, mode: str
) -> None:
    # One argument above the kernel's limit: neither not found nor not runnable
    policy = BurstPolicy(targets={"iso": TargetPolicy(backend="isolated")})
    rc, _ = execute_burst(
        cmd=["true", "x" * 200_000],
        cwd=_repo(tmp_path),
        policy=policy,
        mode_override=mode,  # type: ignore[arg-type]
        poll_interval_seconds=0.05,
        cache_dir=tmp_path / "cache",
    )
    assert rc == 78


def test_killed_isolated_wrapper_is_no_verdict(tmp_path: Path) -> None:
    policy = BurstPolicy(targets={"iso": TargetPolicy(backend="isolated")})
    rc, _ = execute_burst(
        cmd=["sh", "-c", "kill -9 $PPID"],
        cwd=_repo(tmp_path),
        policy=policy,
        mode_override="always",
        poll_interval_seconds=0.05,
        cache_dir=tmp_path / "cache",
    )
    assert rc == 78


def test_wrapped_task_command_not_found(tmp_path: Path) -> None:
    res = run_wrapped_task(
        cmd=["no-such-command-dop"],
        cwd=tmp_path,
        artifacts_dir=tmp_path / "art",
        timeout_seconds=10,
        echo_stdout=False,
        run_id="r1",
    )
    assert res.exit_code == 127
    assert "no-such-command-dop" in (tmp_path / "art" / "log.txt").read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "content",
    [
        b"burst: [unclosed\n",
        b"burst:\n  local_wrokers: 3\n",
        b"burst:\n  local_workers: many\n  under_minutes: -1\n",
        b"- a list\n",
        b"burst: \xff\n",
    ],
)
@pytest.mark.parametrize("args", [["--local", "--", "true"], ["--cost"], ["--policy-show"]])
def test_broken_policy_exits_2_with_one_line(
    tmp_path: Path, content: bytes, args: list[str]
) -> None:
    policy = tmp_path / "policy.yaml"
    policy.write_bytes(content)
    result = CliRunner().invoke(app, ["--policy", str(policy), *args])
    assert result.exit_code == 2, result.output
    lines = result.stderr.splitlines()
    assert len(lines) == 1, result.stderr
    assert lines[0].startswith(f"burst: invalid policy {policy}: ")


def test_own_error_exits_78_with_one_line(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("disk on\nfire")

    monkeypatch.setattr("dop_burst.cli.execute_burst", _boom)
    result = CliRunner().invoke(app, ["--local", "--", "true"])
    assert result.exit_code == 78
    assert result.stderr.splitlines() == ["burst: error: RuntimeError: disk on fire"]


def test_local_run_that_burst_fails_on_exits_78_and_enters_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("no more locks")

    monkeypatch.setattr("dop_burst.runner.acquire_local_slots", _boom)
    cache = tmp_path / "cache"
    errors: list[str] = []
    rc, _ = execute_burst(
        cmd=["true"],
        cwd=_repo(tmp_path),
        policy=BurstPolicy(),
        mode_override="never",
        cache_dir=cache,
        write_err=errors.append,
    )
    assert rc == 78
    assert "no more locks" in "".join(errors)
    assert [r.exit_code for r in read_finished_runs(cache)] == [78]


def test_history_that_cannot_be_written_keeps_the_verdict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("read-only")

    monkeypatch.setattr("dop_burst.runner.record_wall_seconds", _boom)
    monkeypatch.setattr("dop_burst.runner.record_finished_run", _boom)
    errors: list[str] = []
    rc, _ = execute_burst(
        cmd=["true"],
        cwd=_repo(tmp_path),
        policy=BurstPolicy(),
        mode_override="never",
        cache_dir=tmp_path / "cache",
        write_err=errors.append,
    )
    assert rc == 0
    assert "read-only" in "".join(errors)


def test_unreadable_ledger_line_is_skipped_with_a_warning(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    entry = CostEntry(
        timestamp=datetime.now(UTC).isoformat(),
        run_id="r1",
        target="t",
        backend="isolated",
        cost_usd=0.5,
        duration_seconds=1.0,
        cpus=1,
        memory_gib=1,
        exit_code=0,
    )
    record_cost(tmp_path, entry)
    with (tmp_path / "cost.jsonl").open("ab") as fh:
        fh.write(b"\xff\xfe\n{half\n")
        fh.write(entry.model_copy(update={"timestamp": "yesterday"}).model_dump_json().encode())
        fh.write(b"\n")
    record_cost(tmp_path, entry)

    assert summarize_costs(tmp_path).day_usd == 1.0
    warnings = capsys.readouterr().err.splitlines()
    assert [w.split(":", 3)[2].strip() for w in warnings] == [
        f"skipping unreadable line {n} of {tmp_path / 'cost.jsonl'}" for n in (2, 3, 4)
    ]
    # A status stream reads the ledger again and again
    summarize_costs(tmp_path)
    assert capsys.readouterr().err == ""


def test_run_with_an_unreadable_ledger_byte_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "cost.jsonl").write_bytes(b"\xff\n")
    monkeypatch.setenv("DOP_BURST_CACHE_DIR", str(cache))
    policy = tmp_path / "policy.yaml"
    policy.write_text(
        yaml.safe_dump({"burst": {"targets": {"iso": {"backend": "isolated"}}}}), encoding="utf-8"
    )
    result = CliRunner().invoke(app, ["--policy", str(policy), "--cost", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["targets"]["iso"]["spent"]["month_usd"] == 0.0
