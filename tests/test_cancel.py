"""Cancel ends the command, returns 79, books the cost and closes the remote record."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

import dop_burst.cancel
from dop_burst.cost import read_cost_entries
from dop_burst.policy import BurstPolicy, BurstRoute, TargetPolicy
from dop_burst.protocols import (
    CANCELLED_EXIT,
    REMOTE_FAILED_EXIT,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskOutcome,
)
from dop_burst.runner import MAX_UNREADABLE_POLLS, execute_burst, request_cancel
from dop_burst.slots import (
    ActiveRun,
    acquire_local_slots,
    list_active_runs,
    read_cancel_mark,
    read_finished_runs,
    register_active_run,
)
from dop_burst.testing import FakeBurstBackend

_CANCEL_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)

# A background process starts with some signals ignored, which burst would respect.
_BURST_CLI = (
    "import signal\n"
    "signal.signal(signal.SIGINT, signal.default_int_handler)\n"
    "signal.signal(signal.SIGTERM, signal.SIG_DFL)\n"
    "signal.signal(signal.SIGHUP, signal.SIG_DFL)\n"
    "from dop_burst.cli import main\n"
    "main()\n"
)


def _wait_for(predicate: Callable[[], bool], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def _alive(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"


@pytest.fixture
def harmless_signals() -> Iterator[None]:
    """Keep a signal that burst fails to catch from ending the test process."""
    previous = {s: signal.signal(s, lambda *_: None) for s in _CANCEL_SIGNALS}
    yield
    for signum, handler in previous.items():
        signal.signal(signum, handler)


# --- local route -------------------------------------------------------------


def _start_local(tmp_path: Path, cache: Path, command: str) -> subprocess.Popen[str]:
    env = {**os.environ, "HOME": str(tmp_path), "DOP_BURST_CACHE_DIR": str(cache)}
    env.pop("DOP_BURST", None)
    return subprocess.Popen(
        [sys.executable, "-c", _BURST_CLI, "--local", "--", sys.executable, "-c", command],
        cwd=str(tmp_path),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )


def _command_with_child(tmp_path: Path, cache: Path, *, stubborn_child: bool) -> str:
    """A quiet command with a child, which notes whether the slot is held when told to end."""
    ignore = "signal.signal(signal.SIGTERM, signal.SIG_IGN); " if stubborn_child else ""
    child = f"import signal, time; {ignore}print('up', flush=True); time.sleep(60)"
    return f"""
import fcntl, os, signal, subprocess, sys, time

def on_term(*_):
    fd = os.open({str(cache / "slots" / "unit-0.lock")!r}, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = "free"
    except BlockingIOError:
        state = "held"
    open({str(tmp_path / "slot-at-end")!r}, "w").write(state)
    sys.exit(0)

signal.signal(signal.SIGTERM, on_term)
child = subprocess.Popen([sys.executable, "-c", {child!r}], stdout=subprocess.PIPE)
child.stdout.readline()
open({str(tmp_path / "pids.tmp")!r}, "w").write(f"{{os.getpid()}} {{child.pid}}")
os.replace({str(tmp_path / "pids.tmp")!r}, {str(tmp_path / "pids")!r})
time.sleep(60)
"""


@pytest.mark.parametrize("how", ["ctrl-c", "sigterm", "sighup", "--cancel"])
def test_cancel_ends_the_group_of_a_local_run(tmp_path: Path, how: str) -> None:
    cache = tmp_path / "cache"
    command = _command_with_child(tmp_path, cache, stubborn_child=how == "sigterm")
    burst = _start_local(tmp_path, cache, command)
    pids: list[int] = []
    try:
        _wait_for((tmp_path / "pids").is_file)
        pids = [int(p) for p in (tmp_path / "pids").read_text().split()]
        if how == "--cancel":
            [run] = list_active_runs(cache)
            assert request_cancel(cache, identifier=run.run_id) == [run.run_id]
        else:
            signum = {"ctrl-c": signal.SIGINT, "sigterm": signal.SIGTERM, "sighup": signal.SIGHUP}
            burst.send_signal(signum[how])
        _, stderr = burst.communicate(timeout=10.0)

        assert burst.returncode == CANCELLED_EXIT, stderr
        _wait_for(lambda: not any(_alive(p) for p in pids), timeout=2.0)
        assert (tmp_path / "slot-at-end").read_text() == "held"
        [finished] = read_finished_runs(cache)
        assert finished.exit_code == CANCELLED_EXIT
        assert list_active_runs(cache) == []
    finally:
        burst.kill()
        for pid in pids:
            if _alive(pid):
                os.kill(pid, signal.SIGKILL)


def test_a_red_local_command_keeps_its_exit_code(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    burst = _start_local(tmp_path, cache, "raise SystemExit(7)")
    try:
        _, stderr = burst.communicate(timeout=10.0)
    finally:
        burst.kill()

    assert burst.returncode == 7, stderr
    [finished] = read_finished_runs(cache)
    assert finished.exit_code == 7


def _note_run(cache: Path, run_id: str, branch: str) -> subprocess.Popen[bytes]:
    """Note a live run on `branch`, with a sleeping process in the place of its `dop-burst`."""
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    register_active_run(
        cache,
        ActiveRun(
            run_id=run_id,
            pid=proc.pid,
            branch=branch,
            mode="local",
            cmd=["true"],
            cwd=".",
            started_at=time.time(),
        ),
    )
    return proc


def test_cancel_signals_the_process_of_the_run(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    proc = _note_run(cache, "one", "topic")
    try:
        assert request_cancel(cache, identifier="one") == ["one"]
        # the signal is what breaks off a run that waits for its provider
        assert proc.wait(timeout=5.0) == -signal.SIGTERM
    finally:
        proc.kill()


def test_cancel_branch_leaves_the_runs_of_other_branches(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    hit = _note_run(cache, "hit", "topic")
    other = _note_run(cache, "other", "main")
    try:
        assert request_cancel(cache, branch="topic") == ["hit"]
        assert hit.wait(timeout=5.0) == -signal.SIGTERM
        assert read_cancel_mark(cache, "other") is None
        with pytest.raises(subprocess.TimeoutExpired):
            other.wait(timeout=0.5)
    finally:
        hit.kill()
        other.kill()


def test_cancel_ends_a_child_that_outlived_the_command(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    command = f"""
import subprocess, sys
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
open({str(tmp_path / "pids")!r}, "w").write(str(child.pid))
"""
    burst = _start_local(tmp_path, cache, command)
    pid = 0
    try:
        _wait_for(lambda: (tmp_path / "pids").is_file() and (tmp_path / "pids").read_text() != "")
        pid = int((tmp_path / "pids").read_text())
        time.sleep(0.5)
        burst.send_signal(signal.SIGTERM)
        _, stderr = burst.communicate(timeout=10.0)
        assert burst.returncode == CANCELLED_EXIT, stderr
        _wait_for(lambda: not _alive(pid), timeout=2.0)
    finally:
        burst.kill()
        if pid and _alive(pid):
            os.kill(pid, signal.SIGKILL)


def test_a_signal_while_waiting_for_a_slot_is_a_cancel(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    holder = acquire_local_slots(cache, run_id="holder", label="full", budget=5, need=5)
    burst = _start_local(tmp_path, cache, "print('never')")
    try:
        _wait_for(lambda: any(r.state == "waiting" for r in list_active_runs(cache)))
        time.sleep(0.3)
        burst.send_signal(signal.SIGTERM)
        stdout, stderr = burst.communicate(timeout=10.0)
        assert burst.returncode == CANCELLED_EXIT, stderr
        assert "never" not in stdout
        [finished] = read_finished_runs(cache)
        assert finished.exit_code == CANCELLED_EXIT
    finally:
        burst.kill()
        holder.release()


# --- remote route ------------------------------------------------------------


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir(exist_ok=True)
    if not (repo / ".git").is_dir():
        (repo / "f.txt").write_text("x\n", encoding="utf-8")
        for args in (["init", "-q"], ["add", "."], ["commit", "-qm", "init"]):
            subprocess.run(
                ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=repo, check=True
            )
    return repo


def _run_remote(tmp_path: Path, backend: FakeBurstBackend) -> int:
    policy = BurstPolicy(
        targets={"box": TargetPolicy(backend="fake")},
        routes={"default": BurstRoute(mode="always", prefer=["box"])},
    )
    code, _ = execute_burst(
        cmd=["true"],
        cwd=_repo(tmp_path),
        policy=policy,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: backend,
        poll_interval_seconds=0.02,
        write_err=lambda _: None,
        write_out=lambda _: None,
    )
    return code


class _Scripted(FakeBurstBackend):
    """A fake whose first execution meets `during_start` or `during_poll`."""

    def __init__(
        self,
        *,
        during_start: Callable[[BurstHandle], None] | None = None,
        during_poll: Callable[[BurstHandle], None] | None = None,
        during_fetch: Callable[[BurstHandle], None] | None = None,
        unreadable_polls: int = 0,
    ) -> None:
        super().__init__()
        self.during_start = during_start
        self.during_poll = during_poll
        self.during_fetch = during_fetch
        self.unreadable_polls = unreadable_polls

    def start(self, req: BurstJobRequest) -> BurstHandle:
        handle = super().start(req)
        hook, self.during_start = self.during_start, None
        if hook is not None:
            hook(handle)
        return handle

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        if self.unreadable_polls:
            self.unreadable_polls -= 1
            _lose(handle)
        hook, self.during_poll = self.during_poll, None
        if hook is not None:
            hook(handle)
        return super().poll(handle, cursor, target_config)

    def fetch_artifacts(
        self, handle: BurstHandle, dest_dir: Path, target_config: Mapping[str, Any]
    ) -> None:
        hook, self.during_fetch = self.during_fetch, None
        if hook is not None:
            hook(handle)
        super().fetch_artifacts(handle, dest_dir, target_config)


def _signal_self(_: BurstHandle) -> None:
    os.kill(os.getpid(), signal.SIGTERM)


def _signal_self_and_hang(handle: BurstHandle) -> None:
    _signal_self(handle)
    time.sleep(30)


def _lose(_: BurstHandle) -> None:
    raise OSError("connection reset")


def _interrupt(_: BurstHandle) -> None:
    raise KeyboardInterrupt


def _records(cache: Path) -> list[dict[str, Any]]:
    return [
        json.loads(f.read_text(encoding="utf-8"))
        for f in sorted((cache / "remote-records").glob("*.json"))
    ]


def _assert_booked_and_closed(tmp_path: Path, code: int) -> None:
    cache = tmp_path / "cache"
    [entry] = read_cost_entries(cache)
    assert entry.exit_code == code
    assert entry.cost_usd > 0
    [record] = _records(cache)
    assert record["finished"] is True
    assert record["exit_code"] == code
    [finished] = read_finished_runs(cache)
    assert finished.exit_code == code
    assert finished.cost_usd == entry.cost_usd
    assert list_active_runs(cache) == []


@pytest.mark.parametrize(
    "backend_kwargs,code,cancels",
    [
        ({"during_poll": _signal_self}, CANCELLED_EXIT, 1),
        ({"unreadable_polls": MAX_UNREADABLE_POLLS}, REMOTE_FAILED_EXIT, 1),
        # the execution is over when its artifacts are collected
        ({"during_fetch": _signal_self_and_hang}, CANCELLED_EXIT, 0),
    ],
    ids=["cancelled", "lost", "cancelled-while-collecting"],
)
def test_every_ending_is_booked_and_closed_and_the_next_call_starts_anew(
    tmp_path: Path,
    harmless_signals: None,
    backend_kwargs: dict[str, Any],
    code: int,
    cancels: int,
) -> None:
    backend = _Scripted(**backend_kwargs)

    assert _run_remote(tmp_path, backend) == code
    _assert_booked_and_closed(tmp_path, code)
    assert len(backend.cancelled_handles) == cancels

    assert _run_remote(tmp_path, backend) == 0
    assert len(backend.started_requests) == 2


def test_a_tree_mismatch_closes_the_record(tmp_path: Path) -> None:
    backend = FakeBurstBackend(override_tree="0" * 40)

    assert _run_remote(tmp_path, backend) == REMOTE_FAILED_EXIT
    _assert_booked_and_closed(tmp_path, REMOTE_FAILED_EXIT)

    backend.override_tree = None
    assert _run_remote(tmp_path, backend) == 0
    assert len(backend.started_requests) == 2


def test_an_ending_no_handler_expects_is_still_booked(tmp_path: Path) -> None:
    backend = _Scripted(during_poll=_interrupt)

    with pytest.raises(KeyboardInterrupt):
        _run_remote(tmp_path, backend)

    _assert_booked_and_closed(tmp_path, REMOTE_FAILED_EXIT)
    assert len(backend.cancelled_handles) == 1


def test_a_backend_that_cannot_estimate_books_the_handle_estimate(
    tmp_path: Path, harmless_signals: None
) -> None:
    class _NoEstimate(_Scripted):
        def start(self, req: BurstJobRequest) -> BurstHandle:
            handle = super().start(req)
            self.estimate_cost_usd = _lose  # type: ignore[assignment]
            return handle

    backend = _NoEstimate(during_poll=_signal_self)

    assert _run_remote(tmp_path, backend) == CANCELLED_EXIT
    _assert_booked_and_closed(tmp_path, CANCELLED_EXIT)


@pytest.mark.parametrize("signum", _CANCEL_SIGNALS, ids=lambda s: s.name)
def test_a_signal_during_start_cancels_the_started_execution(
    tmp_path: Path, harmless_signals: None, signum: signal.Signals
) -> None:
    backend = _Scripted(during_start=lambda _: os.kill(os.getpid(), signum))

    assert _run_remote(tmp_path, backend) == CANCELLED_EXIT
    assert [h.execution_id for h in backend.cancelled_handles] == ["fake-exec-1"]
    assert backend._polls["fake-exec-1"] == 0
    _assert_booked_and_closed(tmp_path, CANCELLED_EXIT)


def test_a_launch_the_cancel_breaks_is_a_cancel(tmp_path: Path, harmless_signals: None) -> None:
    def _killed_launch(handle: BurstHandle) -> None:
        _signal_self(handle)
        raise RuntimeError("launch tool was terminated")

    backend = _Scripted(during_start=_killed_launch)

    assert _run_remote(tmp_path, backend) == CANCELLED_EXIT
    [finished] = read_finished_runs(tmp_path / "cache")
    assert finished.exit_code == CANCELLED_EXIT


def test_a_signal_before_start_launches_nothing(
    tmp_path: Path, harmless_signals: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    import dop_burst.runner

    bundle = dop_burst.runner.create_workspace_bundle

    def _bundle_then_signal(*args: Any, **kwargs: Any) -> Any:
        made = bundle(*args, **kwargs)
        os.kill(os.getpid(), signal.SIGTERM)
        return made

    monkeypatch.setattr(dop_burst.runner, "create_workspace_bundle", _bundle_then_signal)
    backend = FakeBurstBackend()

    assert _run_remote(tmp_path, backend) == CANCELLED_EXIT
    assert backend.started_requests == []
    [finished] = read_finished_runs(tmp_path / "cache")
    assert finished.exit_code == CANCELLED_EXIT


def test_the_cancel_is_sent_while_poll_hangs(tmp_path: Path, harmless_signals: None) -> None:
    backend = _Scripted(during_poll=_signal_self_and_hang)
    started = time.monotonic()

    assert _run_remote(tmp_path, backend) == CANCELLED_EXIT

    assert time.monotonic() - started < 10.0
    assert len(backend.cancelled_handles) == 1


def test_a_slow_cancel_delays_neither_the_booking_nor_the_exit(
    tmp_path: Path, harmless_signals: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    release = threading.Event()
    booked_when_sent: list[bool] = []

    class _SlowCancel(_Scripted):
        def cancel(self, handle: BurstHandle, target_config: Mapping[str, Any]) -> None:
            _wait_for(lambda: bool(read_cost_entries(tmp_path / "cache")), timeout=2.0)
            booked_when_sent.append(True)
            release.wait(30)

    monkeypatch.setattr(dop_burst.cancel, "CANCEL_WAIT_SECONDS", 1.0)
    started = time.monotonic()
    try:
        assert _run_remote(tmp_path, _SlowCancel(during_poll=_signal_self)) == CANCELLED_EXIT
    finally:
        release.set()
    assert time.monotonic() - started < 10.0
    assert booked_when_sent == [True]


@pytest.mark.parametrize("fails_at", ["loading the backend", "making the run directory"])
def test_an_error_before_the_remote_start_leaves_no_signal_handler(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails_at: str
) -> None:
    before = [signal.getsignal(signum) for signum in _CANCEL_SIGNALS]
    installed: list[bool] = []
    policy = BurstPolicy(
        targets={"box": TargetPolicy(backend="fake")},
        routes={"default": BurstRoute(mode="always", prefer=["box"])},
    )

    def _fail(*_args: object, **_kwargs: object) -> Any:
        installed.append(signal.getsignal(signal.SIGTERM) != before[1])
        raise RuntimeError("no")

    def _load(_name: str) -> FakeBurstBackend:
        # the route decision loads the backend once, before the run is registered
        if fails_at == "loading the backend" and list_active_runs(tmp_path / "cache"):
            _fail()
        return FakeBurstBackend()

    if fails_at == "making the run directory":
        monkeypatch.setattr("dop_burst.runner.tempfile.mkdtemp", _fail)
    with pytest.raises(RuntimeError, match="no"):
        execute_burst(
            cmd=["true"],
            cwd=_repo(tmp_path),
            policy=policy,
            cache_dir=tmp_path / "cache",
            backend_loader=_load,
            write_err=lambda _: None,
            write_out=lambda _: None,
        )
    assert installed == [True]
    assert [signal.getsignal(signum) for signum in _CANCEL_SIGNALS] == before


def test_the_watchdog_verdict_stands(tmp_path: Path) -> None:
    class _Hung(FakeBurstBackend):
        def poll(
            self,
            handle: BurstHandle,
            cursor: Mapping[str, int],
            target_config: Mapping[str, Any],
        ) -> BurstPoll:
            polled = super().poll(handle, cursor, target_config)
            return polled.model_copy(
                update={"done": False, "tasks": {"run": TaskOutcome(key="run", done=False)}}
            )

    policy = BurstPolicy(
        targets={"box": TargetPolicy(backend="fake")},
        routes={"default": BurstRoute(mode="always", prefer=["box"])},
    )
    backend = _Hung()
    code, _ = execute_burst(
        cmd=["true"],
        cwd=_repo(tmp_path),
        policy=policy,
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: backend,
        poll_interval_seconds=0.02,
        watchdog_grace_seconds=0.05,
        write_err=lambda _: None,
        write_out=lambda _: None,
    )
    assert code == 0
    _assert_booked_and_closed(tmp_path, 0)


def test_sigterm_ends_children_in_sessions_of_their_own(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    # One child notes whether the slot is held when told to end, one ignores being told.
    polite = f"""
import fcntl, os, signal, sys, time

def on_term(*_):
    fd = os.open({str(cache / "slots" / "unit-0.lock")!r}, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = "free"
    except BlockingIOError:
        state = "held"
    open({str(tmp_path / "slot-at-end")!r}, "w").write(state)
    sys.exit(0)

signal.signal(signal.SIGTERM, on_term)
print("up", flush=True)
time.sleep(60)
"""
    stubborn = (
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "print('up', flush=True); time.sleep(60)"
    )
    command = f"""
import os, subprocess, sys, time
children = [
    subprocess.Popen(
        [sys.executable, "-c", code], stdout=subprocess.PIPE, start_new_session=True
    )
    for code in ({polite!r}, {stubborn!r})
]
for child in children:
    child.stdout.readline()
open({str(tmp_path / "pids.tmp")!r}, "w").write(" ".join(str(c.pid) for c in children))
os.replace({str(tmp_path / "pids.tmp")!r}, {str(tmp_path / "pids")!r})
time.sleep(60)
"""
    burst = _start_local(tmp_path, cache, command)
    pids: list[int] = []
    try:
        _wait_for((tmp_path / "pids").is_file)
        pids = [int(p) for p in (tmp_path / "pids").read_text().split()]
        burst.send_signal(signal.SIGTERM)
        _, stderr = burst.communicate(timeout=10.0)

        assert burst.returncode == CANCELLED_EXIT, stderr
        assert [p for p in pids if _alive(p)] == []
        assert (tmp_path / "slot-at-end").read_text() == "held"
    finally:
        burst.kill()
        for pid in pids:
            if _alive(pid):
                os.kill(pid, signal.SIGKILL)


def test_sigterm_ends_the_command_of_a_nested_run(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    # The inner command leads a session of its own and ignores the signal, so the inner run
    # is killed before it gets to end it.
    inner = f"""
import os, signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
open({str(tmp_path / "pids.tmp")!r}, "w").write(str(os.getpid()))
os.replace({str(tmp_path / "pids.tmp")!r}, {str(tmp_path / "pids")!r})
time.sleep(60)
"""
    command = f"""
import subprocess, sys
burst = [sys.executable, "-c", {_BURST_CLI!r}, "--local", "--ignore-slots", "--"]
subprocess.run([*burst, sys.executable, "-c", {inner!r}])
"""
    burst = _start_local(tmp_path, cache, command)
    pid = 0
    try:
        _wait_for((tmp_path / "pids").is_file)
        pid = int((tmp_path / "pids").read_text())
        burst.send_signal(signal.SIGTERM)
        _, stderr = burst.communicate(timeout=10.0)

        assert burst.returncode == CANCELLED_EXIT, stderr
        assert not _alive(pid)
    finally:
        burst.kill()
        if pid and _alive(pid):
            os.kill(pid, signal.SIGKILL)
