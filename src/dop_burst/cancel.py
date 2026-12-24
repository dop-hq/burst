"""Operator cancel: signals, ending a local command, and sending the remote cancel."""

from __future__ import annotations

import os
import signal
import subprocess
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from types import FrameType
from typing import Any

from dop_burst.protocols import BurstBackend, BurstHandle
from dop_burst.wrapper import find_marked_pids

CANCEL_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
# A caller that signals a run kills it 10 seconds later.
KILL_GRACE_SECONDS = 5.0
CANCEL_WAIT_SECONDS = 8.0


class Cancelled(BaseException):
    """Breaks off a blocking call inside `CancelSignals.interruptible()`.

    It derives from `BaseException` so that no `except Exception` of a backend swallows it.
    """


@contextmanager
def restored_signal_handlers() -> Iterator[None]:
    """Put the handlers of `CANCEL_SIGNALS` back when the block ends, however it ends."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = {signum: signal.getsignal(signum) for signum in CANCEL_SIGNALS}
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, signal.SIG_DFL if handler is None else handler)


class CancelSignals:
    """Keeps `SIGINT`, `SIGTERM` and `SIGHUP` from killing a run, and remembers them.

    A signal the process was started to ignore (as under `nohup`) stays ignored.
    Handlers exist on the main thread only; elsewhere `received` stays `False`.
    `restored_signal_handlers()` around the run takes them away again.
    """

    def __init__(self) -> None:
        self.received = False
        self._armed = False

    def install(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        for signum in CANCEL_SIGNALS:
            if signal.getsignal(signum) != signal.SIG_IGN:
                signal.signal(signum, self._on_signal)

    def _on_signal(self, _signum: int, _frame: FrameType | None) -> None:
        self.received = True
        if self._armed:
            # once only, so that a second signal does not break off the clean-up
            self._armed = False
            raise Cancelled

    @contextmanager
    def interruptible(self) -> Iterator[None]:
        """Raise `Cancelled` out of the block on a signal, or at once if one already arrived."""
        self._armed = True
        try:
            if self.received:
                raise Cancelled
            yield
        finally:
            self._armed = False


def _group_exists(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def command_mark(run_id: str) -> str:
    """Name the variable that marks every process of one local run.

    Each run has a name of its own, so a run inside another keeps the mark of the outer one.
    A shell drops a variable whose name is no identifier, hence the underscores.
    """
    return f"DOP_BURST_MARK_{run_id.replace('-', '_')}"


def _marked_outside_group(env_name: str, pgid: int) -> list[int]:
    found: list[int] = []
    for pid, _ in find_marked_pids("1", env_name):
        with suppress(OSError):
            if os.getpgid(pid) != pgid:
                found.append(pid)
    return found


def _signal_command(pgid: int, env_name: str, signum: signal.Signals) -> None:
    with suppress(OSError):
        os.killpg(pgid, signum)
    for pid in _marked_outside_group(env_name, pgid):
        with suppress(OSError):
            os.kill(pid, signum)


def _wait_until_ended(proc: subprocess.Popen[bytes], env_name: str, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while True:
        proc.poll()  # an unreaped leader would keep the group alive
        if not _group_exists(proc.pid) and not _marked_outside_group(env_name, proc.pid):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)


def end_command(proc: subprocess.Popen[bytes], env_name: str) -> None:
    """End the command `proc` and its children: `SIGTERM`, a grace period, `SIGKILL`.

    This takes the process group `proc` leads and every process that carries the mark
    `env_name`, so a child in a session of its own ends too.
    """
    _signal_command(proc.pid, env_name, signal.SIGTERM)
    if _wait_until_ended(proc, env_name, KILL_GRACE_SECONDS):
        return
    _signal_command(proc.pid, env_name, signal.SIGKILL)
    _wait_until_ended(proc, env_name, 2.0)


def send_cancel(
    backend: BurstBackend,
    handle: BurstHandle,
    target_config: Mapping[str, Any],
) -> threading.Thread:
    """Call `backend.cancel()` beside the run, so that a slow provider holds up nothing else."""

    def _send() -> None:
        with suppress(Exception):
            backend.cancel(handle, target_config)

    sender = threading.Thread(target=_send, daemon=True)
    sender.start()
    return sender


def wait_for_cancel(sender: threading.Thread) -> None:
    """Give a cancel sent by `send_cancel` its time, within the caller's grace period."""
    sender.join(timeout=CANCEL_WAIT_SECONDS)
