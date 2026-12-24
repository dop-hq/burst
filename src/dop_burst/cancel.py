"""Operator cancel: signals, ending a local process group, and sending the remote cancel."""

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

CANCEL_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
# A caller that signals a run kills it 10 seconds later.
KILL_GRACE_SECONDS = 5.0
CANCEL_WAIT_SECONDS = 8.0


class Cancelled(BaseException):
    """Breaks off a blocking call inside `CancelSignals.interruptible()`.

    It derives from `BaseException` so that no `except Exception` of a backend swallows it.
    """


class CancelSignals:
    """Keeps `SIGINT`, `SIGTERM` and `SIGHUP` from killing a run, and remembers them.

    A signal the process was started to ignore (as under `nohup`) stays ignored.
    Handlers exist on the main thread only; elsewhere `received` stays `False`.
    """

    def __init__(self) -> None:
        self.received = False
        self._armed = False
        self._previous: dict[int, Any] = {}

    def install(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        for signum in CANCEL_SIGNALS:
            previous = signal.getsignal(signum)
            if previous == signal.SIG_IGN:
                continue
            signal.signal(signum, self._on_signal)
            self._previous[signum] = signal.SIG_DFL if previous is None else previous

    def restore(self) -> None:
        for signum, handler in self._previous.items():
            signal.signal(signum, handler)
        self._previous.clear()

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


def end_process_group(proc: subprocess.Popen[bytes]) -> None:
    """End every process in the group `proc` leads: `SIGTERM`, a grace period, `SIGKILL`."""
    with suppress(OSError):
        os.killpg(proc.pid, signal.SIGTERM)
    deadline = time.monotonic() + KILL_GRACE_SECONDS
    while time.monotonic() < deadline:
        proc.poll()  # an unreaped leader would keep the group alive
        if not _group_exists(proc.pid):
            return
        time.sleep(0.05)
    with suppress(OSError):
        os.killpg(proc.pid, signal.SIGKILL)
    with suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=2.0)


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
