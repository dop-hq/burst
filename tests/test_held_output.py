"""A process that outlives its command and holds `stdout` open does not keep the run open."""

from __future__ import annotations

import os
import signal
import sys
import time
from pathlib import Path

from dop_burst.policy import BurstPolicy, BurstRoute
from dop_burst.runner import execute_burst
from dop_burst.slots import acquire_local_slots, list_active_runs


def test_a_local_run_ends_with_its_command_and_frees_its_slot(tmp_path: Path) -> None:
    pid_file = tmp_path / "pid"
    command = (
        "import subprocess, sys; "
        "p = subprocess.Popen(['sleep', '30']); "
        f"open({str(pid_file)!r}, 'w').write(str(p.pid)); "
        "print('x' * 200_000); print('last', end=''); sys.exit(5)"
    )
    cache = tmp_path / "cache"
    policy = BurstPolicy(local_workers=1, routes={"default": BurstRoute(mode="never")})
    started = time.monotonic()
    try:
        code, _ = execute_burst(
            cmd=[sys.executable, "-c", command],
            cwd=tmp_path,
            policy=policy,
            cache_dir=cache,
            quiet=True,
        )
        assert code == 5
        assert time.monotonic() - started < 10
        assert list_active_runs(cache) == []
        grant = acquire_local_slots(
            cache, run_id="next", label="next", budget=1, need=1, wait_timeout_s=1.0
        )
        grant.release()
        [log] = cache.glob("logs/*/log.txt")
        assert log.read_text().endswith("x\nlast")
    finally:
        if pid_file.is_file():
            os.kill(int(pid_file.read_text()), signal.SIGKILL)


def test_a_process_that_keeps_writing_does_not_keep_a_local_run_open(tmp_path: Path) -> None:
    # finite, so a run that waits for it fails the test instead of hanging it
    ticker = (
        "import time\n"
        "end = time.monotonic() + 20\n"
        "while time.monotonic() < end: print('tick', flush=True); time.sleep(0.01)"
    )
    command = f"import subprocess, sys; subprocess.Popen([sys.executable, '-c', {ticker!r}])"
    policy = BurstPolicy(local_workers=1, routes={"default": BurstRoute(mode="never")})
    started = time.monotonic()
    code, _ = execute_burst(
        cmd=[sys.executable, "-c", command],
        cwd=tmp_path,
        policy=policy,
        cache_dir=tmp_path / "cache",
        quiet=True,
    )
    assert code == 0
    assert time.monotonic() - started < 10
