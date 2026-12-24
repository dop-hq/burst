"""Comprehensive tests for dop-burst-rwx covering known RWX runtime traps."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from fake_rwx import create_fake_rwx

from dop_burst.bundle import create_workspace_bundle
from dop_burst.policy import BurstPolicy, BurstRoute, CostLimits, TargetPolicy
from dop_burst.protocols import (
    REMOTE_FAILED_EXIT,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskSpec,
)
from dop_burst.runner import decide_route, execute_burst
from dop_burst.testing import BACKEND_CONTRACT_CHECKS
from dop_burst_rwx import backend as rwx_backend
from dop_burst_rwx.backend import RwxBurstBackend
from dop_burst_rwx.billing import read_rwx_billing
from dop_burst_rwx.definition import generate_default_ci_yml
from dop_burst_rwx.sizing import (
    RWX_MIN_BILLED_SECONDS,
    USD_PER_VCPU_SECOND_CO,
    estimate_task_cost_usd,
    fit_rwx_cpus,
)


@pytest.fixture(autouse=True)
def _outside_a_burst_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """The suite may itself run under dop-burst, which makes each run in it a nested one."""
    monkeypatch.delenv("DOP_BURST_RUN_ID", raising=False)
    monkeypatch.delenv("DOP_BURST_GROUP", raising=False)


def _git(cwd: Path, *args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=str(cwd), text=True).strip()


def _init_repo(repo: Path, *, origin: str = "https://github.com/example/repo.git") -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.name", "test")
    _git(repo, "config", "user.email", "test@local")
    _git(repo, "remote", "add", "origin", origin)
    (repo / "old.txt").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
    subprocess.run(["git", "commit", "-q", "-m", "initial"], cwd=str(repo), check=True)


def _rwx_policy(
    rwx_bin: Path,
    *,
    allowed_origins: list[str] | None = None,
    skip_billing_api: bool = True,
    day_usd: float = 5.0,
) -> BurstPolicy:
    return BurstPolicy(
        under_minutes=0.0,
        local_workers=1,
        default_route="default",
        targets={
            "rwx-main": TargetPolicy(
                backend="rwx",
                cpus=8,
                memory_gib=16,
                timeout_minutes=15,
                allowed_origins=allowed_origins or [],
                limits=CostLimits(day_usd=day_usd, week_usd=20.0, month_usd=50.0),
                options={
                    "rwx_bin": str(rwx_bin),
                    "skip_billing_api": skip_billing_api,
                },
            )
        },
        routes={"default": BurstRoute(mode="always", prefer=["rwx-main"])},
    )


@pytest.mark.parametrize(
    "name,check_fn",
    BACKEND_CONTRACT_CHECKS,
    ids=[n for n, _ in BACKEND_CONTRACT_CHECKS],
)
def test_rwx_backend_passes_full_contract_kit(
    name: str,
    check_fn: object,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    backend = RwxBurstBackend()

    # Tell RwxBurstBackend where each contract check's sample repo lives under tmp_path.
    # For `contract_version`, no repo is created.
    repo_map = {
        "green_and_red_exit_codes": tmp_path / "repo-exit",
        "workspace_fidelity": tmp_path / "repo-fidelity",
        "orphan_process_cleanup": tmp_path / "repo-orphan",
        "artifacts_roundtrip": tmp_path / "repo-art",
        "cancel": tmp_path / "repo-cancel",
    }
    cfg: dict[str, object] = {
        "rwx_bin": str(rwx_bin),
        "skip_billing_api": True,
        # The kit's sample repos have no `origin`.
        "repository": "https://github.com/example/repo.git",
    }
    if name in repo_map:
        cfg["cwd"] = str(repo_map[name])

    assert callable(check_fn)
    check_fn(backend, cfg, tmp_path)


def test_rwx_git_ls_files_sees_renamed_files_and_ci_is_unset(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Traps 5 & 7: git add -A updates stale index after RWX patch, and CI=true is unset."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo"
    _init_repo(repo)
    _git(repo, "mv", "old.txt", "renamed.txt")

    check_cmd = [
        sys.executable,
        "-c",
        (
            "import os, subprocess; "
            "assert 'CI' not in os.environ, f'CI leaked: {os.environ.get(\"CI\")}'; "
            "files = subprocess.check_output(['git', 'ls-files'], text=True).splitlines(); "
            "assert 'renamed.txt' in files and 'old.txt' not in files, files; "
            "print('rename-and-ci-ok')"
        ),
    ]
    out_chunks: list[str] = []
    code, decision = execute_burst(
        cmd=check_cmd,
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: RwxBurstBackend(),
        write_out=out_chunks.append,
    )
    assert decision.place == "remote"
    assert code == 0
    assert "rename-and-ci-ok" in "".join(out_chunks)


def test_rwx_temp_definition_leaves_clean_working_tree_and_ignores_dot_rwx_in_tree(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Traps 3 & 4: temp .rwx/ definition is cleaned up and .rwx/ is excluded from tree.txt."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo"
    _init_repo(repo)

    # Repo without .rwx/ -> .rwx/ must not be left behind
    code1, _ = execute_burst(
        cmd=[sys.executable, "-c", "print('clean-ok')"],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache1",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
    )
    assert code1 == 0
    assert not (repo / ".rwx").exists()
    assert _git(repo, "status", "--porcelain") == ""

    # Repo WITH a locally modified .rwx/ci.yml -> tree.txt still matches because .rwx/ is excluded
    (repo / ".rwx").mkdir()
    (repo / ".rwx" / "note.txt").write_text("local only rwx note\n", encoding="utf-8")
    code2, _ = execute_burst(
        cmd=[sys.executable, "-c", "print('rwx-excluded-ok')"],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache2",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
    )
    assert code2 == 0


def test_rwx_sizing_compute_optimized_min_60s_and_e2e_cap() -> None:
    """Trap 12: valid RWX sizes, e2e capped at 8 vCPUs, 60s minimum bill on Compute Optimized."""
    assert fit_rwx_cpus(1, task_key="run") == 2
    assert fit_rwx_cpus(6, task_key="run") == 8
    assert fit_rwx_cpus(16, task_key="run") == 16
    assert fit_rwx_cpus(16, task_key="e2e") == 8
    assert fit_rwx_cpus(1, task_key="e2e") == 2

    cost_10s = estimate_task_cost_usd(8, 10.0, task_key="run")
    assert cost_10s == round(RWX_MIN_BILLED_SECONDS * 8 * USD_PER_VCPU_SECOND_CO, 6)
    cost_e2e = estimate_task_cost_usd(16, 10.0, task_key="e2e")
    assert cost_e2e == cost_10s  # e2e capped at 8 cpus


def test_rwx_billing_month_crossover_and_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trap 14: queries previous month at month boundary and fails closed on NaN billing."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))

    (state_dir / "billing.json").write_text(
        json.dumps(
            {
                "months": {
                    "2026-11": [
                        {"Date": "2026-11-28", "CostInDollars": "1.25"},
                        {"Date": "2026-11-20", "CostInDollars": "9.00"},
                    ],
                    "current": [
                        {"Date": "2026-12-01", "CostInDollars": "0.75"},
                        {"Date": "2026-12-02", "CostInDollars": "0.50"},
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    now = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
    reading = read_rwx_billing(rwx_bin=str(rwx_bin), now=now)
    assert reading.day_usd == 0.50
    assert reading.week_usd == 2.50  # 1.25 (Nov 28) + 0.75 (Dec 1) + 0.50 (Dec 2)
    assert reading.month_usd == 1.25  # Dec 1 + Dec 2

    # Fail-closed on NaN / unreadable billing: decide_route MUST stay local!
    (state_dir / "billing.json").write_text(
        json.dumps({"Days": [{"Date": "2026-12-02", "CostInDollars": "NaN"}]}),
        encoding="utf-8",
    )
    with pytest.raises(RuntimeError, match="invalid cost"):
        read_rwx_billing(rwx_bin=str(rwx_bin), now=now)

    repo = tmp_path / "repo-bill"
    _init_repo(repo)
    decision = decide_route(
        policy=_rwx_policy(rwx_bin, skip_billing_api=False),
        cmd=["pytest"],
        repo_id="example",
        cache_dir=tmp_path / "cache",
        cwd=repo,
        backend_loader=lambda _: RwxBurstBackend(),
    )
    assert decision.place == "local"
    assert "billing failed" in decision.reason


def test_rwx_custom_definition_heredoc_wrapping(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trap 9: custom .rwx definition with ${{ init.* }} and quotes runs safely via heredoc."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo-custom"
    _init_repo(repo)

    probe = tmp_path / "probe.yml"
    probe.write_text(
        """
on:
  cli:
    init:
      msg: "hello"
tasks:
  - key: probe
    run: |
      echo "quoted '${{ init.msg }}'"
""",
        encoding="utf-8",
    )
    out_chunks: list[str] = []
    code, decision = execute_burst(
        cmd=["rwx", str(probe)],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        custom_definition=probe,
        definition_init=["msg=from-heredoc"],
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: RwxBurstBackend(),
        write_out=out_chunks.append,
    )
    assert decision.place == "remote"
    assert code == 0
    assert "quoted 'from-heredoc'" in "".join(out_chunks)
    assert not (repo / ".rwx").exists()


def test_origin_guard_keeps_foreign_checkout_local(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trap 13: foreign repo stays local before billing or upload."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    # Even if billing is configured to explode, origin guard blocks before billing runs!
    (state_dir / "billing.json").write_text(json.dumps({"fail": True}), encoding="utf-8")

    foreign = tmp_path / "foreign-repo"
    _init_repo(foreign, origin="https://github.com/other/random.git")

    decision = decide_route(
        policy=_rwx_policy(
            rwx_bin,
            allowed_origins=["git@github.com:example/repo.git"],
            skip_billing_api=False,
        ),
        cmd=["pytest"],
        repo_id="foreign",
        cache_dir=tmp_path / "cache",
        cwd=foreign,
        backend_loader=lambda _: RwxBurstBackend(),
    )
    assert decision.place == "local"
    assert "not in allowed_origins" in decision.reason


def test_multi_task_split_verdict_never_false_green(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trap 15: run green + e2e red => 1; run green + e2e missing artifact => 78."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo-split"
    _init_repo(repo)

    # Case 1: run=0, e2e=5 -> overall exit 5
    code_red, _ = execute_burst(
        cmd=[sys.executable, "-c", "print('run-ok')"],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        extra_tasks=[
            TaskSpec(key="e2e", cpus=16, cmd=[sys.executable, "-c", "import sys; sys.exit(5)"])
        ],
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache1",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
    )
    assert code_red == 5

    # Case 2: run=0, e2e drops its artifact tar -> must be 78 (never 0!)
    monkeypatch.setenv("FAKE_RWX_DROP_ARTIFACTS", "e2e")
    code_missing, _ = execute_burst(
        cmd=[sys.executable, "-c", "print('run-ok')"],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        extra_tasks=[TaskSpec(key="e2e", cpus=8, cmd=[sys.executable, "-c", "print('e2e-ok')"])],
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache2",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
    )
    assert code_missing == REMOTE_FAILED_EXIT


def test_every_task_of_a_run_from_a_subdirectory_runs_there(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo-sub"
    _init_repo(repo)
    sub = repo / "it's a sub dir"
    sub.mkdir()
    (sub / "here.txt").write_text("x\n", encoding="utf-8")
    check = [sys.executable, "-c", "import pathlib; assert pathlib.Path('here.txt').is_file()"]

    code, _ = execute_burst(
        cmd=check,
        cwd=sub,
        policy=_rwx_policy(rwx_bin),
        extra_tasks=[TaskSpec(key="e2e", cpus=8, cmd=check)],
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
    )

    assert code == 0


def test_a_task_beside_another_reports_its_progress_and_the_run_is_named_by_its_label(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The log prefixes lines with their task; a progress line keeps its own form."""
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo-progress"
    _init_repo(repo)
    said: list[str] = []
    script = "print('burst: progress={\"done\":2,\"total\":4}'); print('hello')"
    code, _ = execute_burst(
        cmd=[sys.executable, "-c", script],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        label="verify",
        extra_tasks=[TaskSpec(key="e2e", cpus=8, cmd=[sys.executable, "-c", "print('e2e-ok')"])],
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: RwxBurstBackend(),
        write_out=said.append,
    )
    assert code == 0
    text = "".join(said)
    assert "run: hello\n" in text
    assert "burst: progress=" not in text
    git = ["git", "-C", str(repo)]
    sha = subprocess.check_output([*git, "rev-parse", "--short", "HEAD"], text=True).strip()
    branch = subprocess.check_output([*git, "branch", "--show-current"], text=True).strip()
    (title,) = [p.read_text(encoding="utf-8") for p in state_dir.glob("*/title.txt")]
    assert title == f"verify · {branch} @ {sha}"


_TWO_TASKS = """
tasks:
  - key: one
    run: |
      printf 'no newline'
  - key: two
    run: |
      echo two-ok
      HOLD
"""


@pytest.mark.parametrize(
    "hold", ["true", "env -i sleep 60 &"], ids=["both-end", "one-stays-open"]
)
def test_definition_with_two_green_tasks_is_green_and_watched(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    hold: str,
) -> None:
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo-two"
    _init_repo(repo)
    probe = tmp_path / "probe.yml"
    probe.write_text(_TWO_TASKS.replace("HOLD", hold), encoding="utf-8")
    errors: list[str] = []
    started = time.monotonic()
    code, _ = execute_burst(
        cmd=["rwx", str(probe)],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        custom_definition=probe,
        poll_interval_seconds=0.1,
        watchdog_grace_seconds=1.0,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
        write_err=errors.append,
    )
    assert code == 0, errors
    assert time.monotonic() - started < 30
    assert ("watchdog cancelling" in "".join(errors)) is (hold != "true")


def test_rwx_without_artifacts_gives_no_verdict(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    monkeypatch.setenv("FAKE_RWX_DROP_ARTIFACTS", "run")
    repo = tmp_path / "repo-noart"
    _init_repo(repo)
    code, _ = execute_burst(
        cmd=["true"],
        cwd=repo,
        policy=_rwx_policy(rwx_bin),
        poll_interval_seconds=0.1,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: RwxBurstBackend(),
        quiet=True,
    )
    assert code == REMOTE_FAILED_EXIT


def _finish(backend: RwxBurstBackend, handle: BurstHandle, cfg: dict[str, Any]) -> BurstPoll:
    cursor: dict[str, int] = {}
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        poll = backend.poll(handle, cursor, cfg)
        cursor = dict(poll.cursor)
        if poll.done:
            return poll
        time.sleep(0.1)
    raise AssertionError("the run never ends")


@pytest.mark.parametrize(
    "script",
    ["echo started; sleep 60", "trap '' TERM; echo started; while :; do sleep 0.2; done"],
)
def test_a_command_over_its_limit_ends_with_124_and_its_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str
) -> None:
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo"
    _init_repo(repo)
    backend = RwxBurstBackend()
    cfg = {"rwx_bin": str(rwx_bin), "cwd": str(repo)}
    handle = backend.start(
        BurstJobRequest(
            run_id="r-timeout",
            title="t",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=["bash", "-c", script], timeout_seconds=1)],
            target_config=cfg,
        )
    )

    poll = _finish(backend, handle, cfg)
    backend.fetch_artifacts(handle, tmp_path / "art", cfg)

    assert poll.tasks["run"].exit_code == 124
    assert json.loads((tmp_path / "art" / "run.json").read_text())["exit_code"] == 124
    assert "started" in (tmp_path / "art" / "log.txt").read_text()
    # The task outlives the command limit by what setup and upload need.
    inits = json.loads((state_dir / handle.execution_id / "inits.json").read_text())
    assert inits["run-timeout"] == "11m"


def test_a_custom_definition_over_its_limit_ends_with_124(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rwx_bin, state_dir = create_fake_rwx(tmp_path)
    monkeypatch.setenv("FAKE_RWX_STATE_DIR", str(state_dir))
    repo = tmp_path / "repo"
    _init_repo(repo)
    probe = tmp_path / "probe.yml"
    probe.write_text("tasks:\n  - key: probe\n    run: sleep 60\n", encoding="utf-8")
    backend = RwxBurstBackend()
    cfg = {"rwx_bin": str(rwx_bin), "cwd": str(repo), "custom_definition": str(probe)}
    handle = backend.start(
        BurstJobRequest(
            run_id="r-custom",
            title="t",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=["rwx"], timeout_seconds=1)],
            target_config=cfg,
        )
    )

    assert _finish(backend, handle, cfg).tasks["probe"].exit_code == 124


@pytest.mark.parametrize(
    ("body", "told"),
    [
        ("echo 'login expired' >&2; exit 1", "login expired"),
        ("echo '{\"error\": \"run not found\"}'; exit 1", "exit 1"),
        ("sleep 30", "timed out"),
    ],
)
def test_unreadable_results_are_reported_as_such(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, body: str, told: str
) -> None:
    monkeypatch.setattr(rwx_backend, "QUERY_TIMEOUT_SECONDS", 0.5)
    rwx_bin = tmp_path / "broken-rwx"
    rwx_bin.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    rwx_bin.chmod(0o755)
    handle = BurstHandle(
        run_id="r",
        backend="rwx",
        target="rwx",
        execution_id="01gone",
        started_at=time.time(),
        estimated_cost_usd=0.0,
    )

    poll = RwxBurstBackend().poll(handle, {}, {"rwx_bin": str(rwx_bin)})

    assert not poll.done
    assert told in str(poll.poll_error)


def test_rwx_launch_and_cancel_survive_a_signal_to_the_callers_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A caller signals and then kills the whole group; the `rwx` calls must get through."""
    seen = tmp_path / "seen"
    fake = tmp_path / "rwx"
    fake.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys, time\n"
        f"with open({str(seen)!r}, 'a') as fh:\n"
        "    fh.write(f'{sys.argv[1]} {os.getpgrp()}\\n')\n"
        "if sys.argv[1] == 'run':\n"
        "    print(json.dumps({'RunID': 'r1'}))\n"
        "else:\n"
        "    time.sleep(1.0)\n"
        f"    open({str(tmp_path / 'cancelled')!r}, 'w').close()\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    repo = tmp_path / "repo"
    _init_repo(repo)
    monkeypatch.setattr(rwx_backend, "CANCEL_WAIT_SECONDS", 0.3)
    backend = RwxBurstBackend()
    cfg = {"rwx_bin": str(fake), "cwd": str(repo)}
    handle = backend.start(
        BurstJobRequest(
            run_id="own-group",
            title="own group",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=["true"])],
            target_config=cfg,
        )
    )

    started = time.monotonic()
    backend.cancel(handle, cfg)

    assert time.monotonic() - started < 0.9
    groups = [int(line.split()[1]) for line in seen.read_text().splitlines()]
    assert len(groups) == 2 and os.getpgrp() not in groups
    deadline = time.monotonic() + 5.0
    while not (tmp_path / "cancelled").exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert (tmp_path / "cancelled").exists()


def test_default_definition_keeps_the_repository_url_one_scalar() -> None:
    url = "https://github.com/me/repo\n  - key: pwn\n    run: id"

    doc = yaml.safe_load(generate_default_ci_yml(url))

    assert [task["key"] for task in doc["tasks"]] == ["code", "run", "e2e"]
    assert doc["tasks"][0]["with"]["repository"] == url


def _start_recording_rwx(
    repo: Path, tmp_path: Path, options: dict[str, str] | None = None
) -> tuple[list[str], str]:
    """Start a run against a stand-in `rwx`; return its argument list and the definition."""
    seen = tmp_path / "seen"
    stub = tmp_path / "rwx-stub"
    stub.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, shutil, sys\n"
        f"seen = pathlib.Path({str(seen)!r})\n"
        "seen.mkdir()\n"
        "(seen / 'argv.json').write_text(json.dumps(sys.argv[1:]))\n"
        "shutil.copy(sys.argv[2], seen / 'definition.yml')\n"
        "print(json.dumps({'RunID': 'r1'}))\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    req = BurstJobRequest(
        run_id="origin-run",
        title="origin",
        bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
        tasks=[TaskSpec(cmd=["true"])],
        target_config={"rwx_bin": str(stub), "cwd": str(repo), **(options or {})},
    )
    RwxBurstBackend().start(req)
    argv = json.loads((seen / "argv.json").read_text(encoding="utf-8"))
    return argv, (seen / "definition.yml").read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "origin,options",
    [
        ("https://x-access-token:s3cr3t@github.com/me/repo.git", {}),
        (
            "https://github.com/me/other.git",
            {"repository": "https://x-access-token:s3cr3t@github.com/me/repo.git"},
        ),
    ],
)
def test_definition_and_process_list_omit_the_origin_user_part(
    tmp_path: Path, origin: str, options: dict[str, str]
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo, origin=origin)

    argv, definition = _start_recording_rwx(repo, tmp_path, options)

    assert yaml.safe_load(definition)["tasks"][0]["with"]["repository"] == (
        "https://github.com/me/repo.git"
    )
    assert "s3cr3t" not in definition
    assert "s3cr3t" not in " ".join(argv)


@pytest.mark.parametrize(
    "origin", [None, "/srv/git/repo.git", "https://user:s3/cr3t@github.com/me/repo.git"]
)
def test_start_without_usable_origin_stops_with_a_clear_message(
    tmp_path: Path, origin: str | None
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    if origin is None:
        _git(repo, "remote", "remove", "origin")
    else:
        _git(repo, "remote", "set-url", "origin", origin)

    with pytest.raises(RuntimeError, match="no usable git origin") as raised:
        _start_recording_rwx(repo, tmp_path)

    assert "s3" not in str(raised.value)
    assert not (tmp_path / "seen").exists()
    assert not (repo / ".rwx").exists()
