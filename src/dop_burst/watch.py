"""The `--status --watch` stream: one JSON snapshot per line, whenever something changed."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from pathlib import Path

from dop_burst.cost import ledger_path
from dop_burst.policy import policy_state_path
from dop_burst.slots import runs_dir, runs_history_path

POLL_SECONDS = 0.25
HEARTBEAT_SECONDS = 5.0


def _signature(cache_dir: Path, policy_path: Path | None) -> tuple[tuple[str, int, int], ...]:
    """Name, mtime and size of every file a status snapshot is made from."""
    files = [
        *sorted(runs_dir(cache_dir).glob("*.json")),
        runs_history_path(cache_dir),
        policy_state_path(cache_dir),
        ledger_path(cache_dir),
    ]
    if policy_path is not None:
        files.append(policy_path)
    found: list[tuple[str, int, int]] = []
    for file in files:
        try:
            st = file.stat()
        except OSError:
            continue
        found.append((str(file), st.st_mtime_ns, st.st_size))
    return tuple(found)


def watch_snapshots(
    cache_dir: Path,
    policy_path: Path | None,
    snapshot: Callable[[], str],
    write: Callable[[str], None],
    *,
    poll_seconds: float = POLL_SECONDS,
    heartbeat_seconds: float = HEARTBEAT_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Write a snapshot at once, after every change, and at each heartbeat until the reader goes.

    The heartbeat carries what changes without a file (host load, an expired profile, a dead run)
    and notices a closed pipe.
    """
    parent = os.getppid()
    last: tuple[tuple[str, int, int], ...] | None = None
    written_at = 0.0
    while os.getppid() == parent:
        now = _signature(cache_dir, policy_path)
        if now != last or time.monotonic() - written_at >= heartbeat_seconds:
            last = now
            written_at = time.monotonic()
            try:
                write(snapshot() + "\n")
            except BrokenPipeError:
                return
        sleep(poll_seconds)
