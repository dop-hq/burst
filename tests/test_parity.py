"""Tests for profiles, flock slot queue, push-to-remote, cancel, reuse, merge, and pult JSON."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from functools import partial
from pathlib import Path

import pytest
from typer.testing import CliRunner

from dop_burst import slots
from dop_burst.cli import app
from dop_burst.cost import EXEC_META_FILE_ENV, write_exec_meta
from dop_burst.policy import (
    BurstPolicy,
    BurstProfile,
    BurstRoute,
    CostLimits,
    CostLimitsOverride,
    TargetPolicy,
    cycle_next_profile,
    reset_policy_state,
    resolve_effective_policy,
    set_policy_override,
    set_stored_profile,
    unset_policy_override,
)
from dop_burst.protocols import CANCELLED_EXIT, SLOT_WAIT_EXIT
from dop_burst.runner import decide_route, execute_burst, push_waiting_run, request_cancel
from dop_burst.slots import (
    ActiveRun,
    FinishedRun,
    SlotGrant,
    SlotWaitTimeout,
    acquire_local_slots,
    kept_from,
    open_units,
    prune_burst_cache,
    read_expected_seconds,
    record_finished_run,
    record_wall_seconds,
    register_active_run,
    unregister_active_run,
    wait_notes,
)
from dop_burst.testing.fake_backend import FakeBurstBackend
from dop_burst.wrapper import run_wrapped_task


def _init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.email", "test@local"], cwd=str(repo), check=True)
    (repo / "hello.txt").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
    subprocess.run(["git", "commit", "-qm", "init"], cwd=str(repo), check=True)


def _profile_policy() -> BurstPolicy:
    return BurstPolicy(
        under_minutes=3.0,
        local_workers=4,
        default_route="default",
        default_profile="balanced",
        targets={
            "fake": TargetPolicy(
                backend="fake",
                cpus=4,
                memory_gib=8,
                limits=CostLimits(day_usd=5.0, week_usd=15.0, month_usd=35.0),
            )
        },
        routes={
            "default": BurstRoute(mode="when-busy", prefer=["fake"]),
            "verify": BurstRoute(mode="when-busy", prefer=["fake"]),
            "full": BurstRoute(mode="always", prefer=["fake"]),
        },
        profiles={
            "fast": BurstProfile(
                under_minutes=0.0,
                cpus=8,
                limits=CostLimitsOverride(day_usd=10.0),
                routes={"verify": "always", "full": "always"},
                parts={"full:infra": "local"},
            ),
            "balanced": BurstProfile(
                under_minutes=3.0,
                routes={"verify": "when-busy", "full": "always"},
            ),
            "frugal": BurstProfile(
                under_minutes=10.0,
                routes={"verify": "never", "full": "when-busy"},
            ),
        },
    )


def test_profiles_and_overrides_and_fail_closed_unknown_profile(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    pol = _profile_policy()

    eff = resolve_effective_policy(pol, cache)
    assert eff.profile == "balanced"
    assert eff.profile_from == "default"
    assert eff.policy.routes["verify"].mode == "when-busy"
    assert eff.policy.routes["full"].mode == "always"
    assert eff.broken_reason is None

    set_stored_profile(cache, pol, "fast")
    eff_fast = resolve_effective_policy(pol, cache)
    assert eff_fast.profile == "fast"
    assert eff_fast.profile_from == "stored"
    assert eff_fast.policy.routes["verify"].mode == "always"
    assert eff_fast.policy.targets["fake"].cpus == 8
    assert eff_fast.policy.targets["fake"].limits.day_usd == 10.0
    assert eff_fast.policy.parts["full:infra"] == "local"

    nxt = cycle_next_profile(cache, pol)
    assert nxt == "balanced"
    assert cycle_next_profile(cache, pol) == "frugal"
    assert cycle_next_profile(cache, pol) == "fast"

    set_policy_override(cache, "day", "2.5")
    set_policy_override(cache, "verify", "never")
    eff_ov = resolve_effective_policy(pol, cache)
    assert eff_ov.policy.targets["fake"].limits.day_usd == 2.5
    assert eff_ov.policy.routes["verify"].mode == "never"

    unset_policy_override(cache, "verify")
    assert resolve_effective_policy(pol, cache).policy.routes["verify"].mode == "always"

    reset_policy_state(cache)
    assert resolve_effective_policy(pol, cache).profile == "balanced"

    eff_bad = resolve_effective_policy(pol, cache, profile_override="does-not-exist")
    assert eff_bad.broken_reason is not None
    dec = decide_route(
        policy=eff_bad.policy,
        cmd=["pytest"],
        repo_id="r",
        cache_dir=cache,
        broken_reason=eff_bad.broken_reason,
        backend_loader=lambda _: FakeBurstBackend(),
    )
    assert dec.place == "local"
    assert "does-not-exist" in dec.reason


def test_kept_from_and_open_units_backfill() -> None:
    now = 1000.0
    notes = [
        {"run_id": "big", "since": 100.0, "keep_from": 900.0, "need": 4},
        {"run_id": "other", "since": 200.0, "keep_from": 1500.0, "need": 2},
    ]
    assert kept_from(notes, "small", 950.0, None, now) == [4]
    # Free 2 < kept[0]=4, held ends at 1200, small expects 100s -> ends at 1100 <= 1200 (backfill)
    assert open_units(free=2, kept=[4], ends=[1200.0, 1250.0], expect_s=100.0, now=now) == 2
    # Too slow for backfill -> blocked
    assert open_units(free=2, kept=[4], ends=[1200.0], expect_s=300.0, now=now) == 0


def test_flock_slots_min_workers_and_timeout(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    g1 = acquire_local_slots(
        cache, run_id="r1", label="verify", budget=4, need=3, wait_timeout_s=2.0
    )
    try:
        assert g1.units == 3
        # Small run with min_need=1 starts immediately on the 1 free unit
        g2 = acquire_local_slots(
            cache,
            run_id="r2",
            label="test",
            budget=4,
            need=2,
            min_need=1,
            wait_timeout_s=1.0,
        )
        try:
            assert g2.units == 1
            with pytest.raises(SlotWaitTimeout):
                acquire_local_slots(
                    cache,
                    run_id="r3",
                    label="test",
                    budget=4,
                    need=1,
                    wait_timeout_s=0.2,
                    poll_s=0.05,
                )
        finally:
            g2.release()
    finally:
        g1.release()


def test_file_scaled_duration_expectation(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    record_wall_seconds(cache, "repo", ["vitest"], "local", 20.0, label="related", files_count=4)
    record_wall_seconds(cache, "repo", ["vitest"], "local", 60.0, label="related", files_count=10)
    est = read_expected_seconds(cache, "repo", ["vitest"], "local", label="related", files_count=8)
    assert est is not None
    # median of (5.0, 6.0) = 5.5s/file -> 8 * 5.5 = 44.0s
    assert est == pytest.approx(44.0)


def test_run_json_merge_preserves_existing_metadata(tmp_path: Path) -> None:
    art = tmp_path / "art"
    art.mkdir()
    script = (
        "import json, os, pathlib; "
        "pathlib.Path(os.environ['DOP_BURST_ARTIFACTS'], 'run.json').write_text("
        "json.dumps({'parts': [{'name': 'tests', 'result': 'green'}], 'scope': {'range': 'app'}}))"
    )
    res = run_wrapped_task(
        cmd=[sys.executable, "-c", script],
        cwd=tmp_path,
        artifacts_dir=art,
        timeout_seconds=10,
        tree_hash="abc123",
        echo_stdout=False,
    )
    assert res.exit_code == 0
    meta = json.loads((art / "run.json").read_text(encoding="utf-8"))
    assert meta["exit_code"] == 0
    assert meta["tree"] == "abc123"
    assert meta["parts"] == [{"name": "tests", "result": "green"}]
    assert meta["scope"] == {"range": "app"}


def test_write_exec_meta_accumulates_cost(tmp_path: Path) -> None:
    meta_file = tmp_path / "meta.json"
    env = {EXEC_META_FILE_ENV: str(meta_file)}
    write_exec_meta(
        cost_usd=0.12, backend="gcp", target="t1", run_id="r1", duration_seconds=10.0, env=env
    )
    write_exec_meta(
        cost_usd=0.08, backend="gcp", target="t1", run_id="r2", duration_seconds=5.0, env=env
    )
    data = json.loads(meta_file.read_text(encoding="utf-8"))
    assert data["cost_usd"] == pytest.approx(0.20)
    assert data["duration_ms"] == 15000
    assert data["run_id"] == "r2"


def test_push_waiting_run_to_remote(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cache = tmp_path / "cache"
    pol = _profile_policy()
    fake = FakeBurstBackend(exit_code=0, log_lines=["pushed-ok\n"])

    # Occupy all 4 local workers so the next run waits
    holder = acquire_local_slots(
        cache, run_id="holder", label="full", budget=4, need=4, wait_timeout_s=5.0
    )
    result: dict[str, int] = {}

    def _run_waiter() -> None:
        code, _ = execute_burst(
            cmd=[sys.executable, "-c", "print('local')"],
            cwd=repo,
            policy=pol,
            route_name="verify",
            mode_override="never",
            workers_needed=2,
            wait_timeout_seconds=10.0,
            slot_poll_seconds=0.05,
            poll_interval_seconds=0.05,
            cache_dir=cache,
            backend_loader=lambda _: fake,
            write_err=lambda _: None,
            write_out=lambda _: None,
        )
        result["code"] = code

    t = threading.Thread(target=_run_waiter, daemon=True)
    t.start()
    try:
        # Wait until waiting note appears
        deadline = time.monotonic() + 3.0
        wait_id = None
        while time.monotonic() < deadline:
            active_file = list((cache / "runs").glob("*.json")) if (cache / "runs").is_dir() else []
            for f in active_file:
                data = json.loads(f.read_text(encoding="utf-8"))
                if data.get("state") == "waiting":
                    wait_id = str(data["run_id"])
                    break
            if wait_id:
                break
            time.sleep(0.05)
        assert wait_id is not None

        ok, msg = push_waiting_run(cache, wait_id, force=True, wait_seconds=3.0, poll_seconds=0.05)
        assert ok, msg
        t.join(timeout=5.0)
        assert not t.is_alive()
        assert result["code"] == 0
        assert len(fake.started_requests) == 1
    finally:
        holder.release()


def test_cancel_running_local_run_returns_79(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cache = tmp_path / "cache"
    pol = _profile_policy()
    result: dict[str, int] = {}

    def _run_slow() -> None:
        code, _ = execute_burst(
            cmd=[sys.executable, "-c", "import time; time.sleep(30)"],
            cwd=repo,
            policy=pol,
            mode_override="never",
            workers_needed=1,
            cache_dir=cache,
            write_err=lambda _: None,
            write_out=lambda _: None,
        )
        result["code"] = code

    t = threading.Thread(target=_run_slow, daemon=True)
    t.start()
    deadline = time.monotonic() + 3.0
    run_id = None
    while time.monotonic() < deadline:
        files = list((cache / "runs").glob("*.json")) if (cache / "runs").is_dir() else []
        if files:
            run_id = json.loads(files[0].read_text(encoding="utf-8"))["run_id"]
            break
        time.sleep(0.05)
    assert run_id is not None
    # Mark cancel directly without sending SIGTERM to our own pytest process
    from dop_burst.slots import write_cancel_mark

    write_cancel_mark(cache, run_id, reason="operator stop")
    t.join(timeout=5.0)
    assert not t.is_alive()
    assert result["code"] == CANCELLED_EXIT


def test_finished_remote_reuse_and_fresh_flag(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cache = tmp_path / "cache"
    pol = _profile_policy()
    fake = FakeBurstBackend(exit_code=0, log_lines=["remote-run\n"])
    art1 = tmp_path / "art1"
    art2 = tmp_path / "art2"
    art3 = tmp_path / "art3"

    c1, _ = execute_burst(
        cmd=["pytest", "-q"],
        cwd=repo,
        policy=pol,
        mode_override="always",
        artifacts_out=art1,
        poll_interval_seconds=0.05,
        cache_dir=cache,
        backend_loader=lambda _: fake,
        write_err=lambda _: None,
        write_out=lambda _: None,
    )
    assert c1 == 0
    assert len(fake.started_requests) == 1

    # Second run reuses cached remote result
    c2, _ = execute_burst(
        cmd=["pytest", "-q"],
        cwd=repo,
        policy=pol,
        mode_override="always",
        artifacts_out=art2,
        poll_interval_seconds=0.05,
        cache_dir=cache,
        backend_loader=lambda _: fake,
        write_err=lambda _: None,
        write_out=lambda _: None,
    )
    assert c2 == 0
    assert len(fake.started_requests) == 1
    assert (art2 / "run.json").is_file()

    # --fresh skips reuse and starts a new remote run
    c3, _ = execute_burst(
        cmd=["pytest", "-q"],
        cwd=repo,
        policy=pol,
        mode_override="always",
        fresh=True,
        artifacts_out=art3,
        poll_interval_seconds=0.05,
        cache_dir=cache,
        backend_loader=lambda _: fake,
        write_err=lambda _: None,
        write_out=lambda _: None,
    )
    assert c3 == 0
    assert len(fake.started_requests) == 2


def test_status_history_json_and_detail_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "cache"
    monkeypatch.setenv("DOP_BURST_CACHE_DIR", str(cache))
    log_file = cache / "logs" / "fin-1" / "log.txt"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    log_file.write_text("line one\nline two\n", encoding="utf-8")

    note = register_active_run(
        cache,
        ActiveRun(
            run_id="live-1",
            pid=os.getpid(),
            mode="local",
            cmd=["pytest"],
            cwd=str(tmp_path),
            started_at=time.time() - 10,
            label="verify",
            task_id="T-1",
            branch="main",
            state="running",
            workers=2,
            workers_needed=2,
            budget=5,
        ),
    )
    record_finished_run(
        cache,
        FinishedRun(
            run_id="fin-1",
            pid=999999,
            mode="remote",
            label="full",
            task_id="T-2",
            branch="feat/x",
            cwd=str(tmp_path),
            cmd=["pnpm", "full"],
            started_at=time.time() - 120,
            run_started_at=time.time() - 115,
            ended_at=time.time() - 5,
            waited_seconds=5.0,
            duration_seconds=110.0,
            target="gcp-ultra",
            backend="gcp",
            cost_usd=0.025,
            exit_code=0,
            log_path=str(log_file),
        ),
    )
    try:
        runner = CliRunner()
        res = runner.invoke(app, ["--status", "--history", "--json"])
        assert res.exit_code == 0, res.output
        rows = json.loads(res.output)["runs"]
        assert [r["run_id"] for r in rows] == ["live-1", "fin-1"]
        expected_keys = {
            "run_id",
            "pid",
            "state",
            "mode",
            "label",
            "task_id",
            "branch",
            "cwd",
            "start",
            "ended",
            "min",
            "waited",
            "route",
            "target",
            "backend",
            "slots",
            "gives_up",
            "cost",
            "cost_usd",
            "exit_code",
            "url",
            "log_path",
            "progress",
            "commit_run",
        }
        assert expected_keys <= set(rows[0].keys())
        assert expected_keys <= set(rows[1].keys())

        detail = runner.invoke(app, ["--detail", "fin-1"])
        assert detail.exit_code == 0, detail.output
        assert "line two" in detail.output
        assert "gcp-ultra" in detail.output
    finally:
        unregister_active_run(note)


def test_prune_burst_cache(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    old_dir = cache / "logs" / "old-run"
    new_dir = cache / "logs" / "new-run"
    old_dir.mkdir(parents=True)
    new_dir.mkdir(parents=True)
    (old_dir / "log.txt").write_text("old", encoding="utf-8")
    (new_dir / "log.txt").write_text("new", encoding="utf-8")
    old_ts = time.time() - 20 * 86400
    os.utime(old_dir, (old_ts, old_ts))

    dry = prune_burst_cache(cache, days=14, dry_run=True)
    assert dry["removed_count"] == 1
    assert old_dir.exists()

    real = prune_burst_cache(cache, days=14, dry_run=False)
    assert real["removed_count"] == 1
    assert not old_dir.exists()
    assert new_dir.exists()


def test_request_cancel_remote_calls_backend(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    pol = _profile_policy()
    fake = FakeBurstBackend()
    note = register_active_run(
        cache,
        ActiveRun(
            run_id="rem-cancel-1",
            pid=os.getpid(),
            mode="remote",
            cmd=["pytest"],
            cwd=str(tmp_path),
            started_at=time.time(),
            target="fake",
            backend="fake",
            execution_id="exec-123",
            state="running",
            branch="feat/a",
        ),
    )
    try:
        cancelled = request_cancel(
            cache,
            identifier="rem-cancel-1",
            reason="done",
            policy=pol,
            backend_loader=lambda _: fake,
        )
        assert cancelled == ["rem-cancel-1"]
        assert any(h.execution_id == "exec-123" for h in fake.cancelled_handles)
    finally:
        unregister_active_run(note)


def test_slot_wait_exit_constant() -> None:
    assert SLOT_WAIT_EXIT == 76
    assert CANCELLED_EXIT == 79


@pytest.mark.parametrize(
    ("expect_s", "passes"), [(10.0, True), (900.0, False), (None, False)], ids=str
)
def test_only_a_run_ending_before_every_holder_passes_a_waiting_large_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expect_s: float | None, passes: bool
) -> None:
    monkeypatch.setattr(slots, "SHORT_FIRST_SECONDS", 0.0)
    cache = tmp_path / "cache"
    holder = acquire_local_slots(
        cache, run_id="holder", label="held", budget=4, need=2, expect_s=600.0
    )
    stop = threading.Event()

    def _wait_large() -> None:
        with pytest.raises(SlotWaitTimeout):
            acquire_local_slots(
                cache,
                run_id="large",
                label="large",
                budget=4,
                need=4,
                min_need=3,
                poll_s=0.02,
                check_cancel=stop.is_set,
            )

    large = threading.Thread(target=_wait_large)
    large.start()
    try:
        deadline = time.monotonic() + 5.0
        while not wait_notes(cache):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        acquire = partial(
            acquire_local_slots,
            cache,
            run_id="small",
            label="small",
            budget=4,
            need=1,
            expect_s=expect_s,
            wait_timeout_s=0.3,
            poll_s=0.02,
        )
        if passes:
            acquire().release()
        else:
            with pytest.raises(SlotWaitTimeout):
                acquire()
    finally:
        stop.set()
        large.join()
        holder.release()


def test_a_run_needing_several_workers_starts_despite_a_stream_of_small_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(slots, "SHORT_FIRST_SECONDS", 0.2)
    cache = tmp_path / "cache"

    def small(run_id: str) -> SlotGrant:
        return acquire_local_slots(
            cache,
            run_id=run_id,
            label="small",
            budget=4,
            need=1,
            wait_timeout_s=0.05,
            poll_s=0.01,
        )

    running = small("small-0")
    started = threading.Event()

    def large() -> None:
        grant = acquire_local_slots(
            cache,
            run_id="large",
            label="large",
            budget=4,
            need=4,
            wait_timeout_s=10.0,
            poll_s=0.01,
        )
        started.set()
        grant.release()

    thread = threading.Thread(target=large)
    thread.start()
    try:
        # Each small run starts before the one before it ends, so a slot is always held.
        until = time.monotonic() + 3.0
        number = 0
        while not started.is_set() and time.monotonic() < until:
            number += 1
            try:
                following = small(f"small-{number}")
            except SlotWaitTimeout:
                following = None
            running.release()
            if following is None:
                started.wait(1.0)
                break
            running = following
        assert started.is_set()
    finally:
        running.release()
        thread.join()
