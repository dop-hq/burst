"""Remote task wrapper: process marking, timeout, orphan cleanup, and deterministic exit line."""

from __future__ import annotations

import codecs
import errno
import fcntl
import inspect
import json
import os
import re
import select
import shutil
import signal
import subprocess
import sys
import termios
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import IO

from dop_burst.protocols import TIMEOUT_EXIT

MARK_ENV = "DOP_BURST_MARK"
ARTIFACTS_ENV = "DOP_BURST_ARTIFACTS"
DEDICATED_ENV = "DOP_BURST_DEDICATED"
EXIT_LINE_PREFIX = "burst: exit="
# How long output is still read after a command ended while another process holds it open
OUTPUT_GRACE_SECONDS = 2.0

_EXIT_LINE_RE = re.compile(r"^burst: exit=(-?\d+) run=(\S+) \(body ended, \d+ processes left")


@dataclass(frozen=True)
class WrappedTaskResult:
    """Outcome of running one task through the wrapper."""

    exit_code: int
    duration_seconds: float
    leftover_processes: list[str]
    exit_line: str


class OutputPump(threading.Thread):
    """Pass the output of a command to `sink` on a thread of its own.

    The thread ends with the output. A process that outlives the command can hold the output
    open, so after `command_ended()` it ends `grace` seconds later at the latest, once it has
    read what the pipe holds. It closes the pipe itself: closing it from another thread blocks
    as long as this one reads.
    """

    def __init__(self, stream: IO[bytes], sink: Callable[[str], None]) -> None:
        super().__init__(daemon=True)
        self.caught_up = threading.Event()
        self._stream = stream
        self._sink = sink
        self._deadline: float | None = None

    def command_ended(self, grace: float) -> None:
        """Start the grace period; `caught_up` is set once the pipe has nothing left to read."""
        if self._deadline is None:
            self._deadline = time.monotonic() + grace

    def run(self) -> None:
        fd = self._stream.fileno()
        poller = select.poll()
        poller.register(fd, select.POLLIN)
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        # what the pipe held when the grace period ran out; None before that
        left: int | None = None
        try:
            while True:
                # read before polling, so an empty pipe seen here is one the command left
                deadline = self._deadline
                expired = deadline is not None and time.monotonic() >= deadline
                ready = bool(poller.poll(0 if expired else 50))
                if deadline is not None and not ready:
                    self.caught_up.set()
                if expired:
                    # Only that much is still read, however often another process writes.
                    if left is None:
                        pending = fcntl.ioctl(fd, termios.FIONREAD, bytes(4))
                        left = int.from_bytes(pending, sys.byteorder)
                    if not ready or left <= 0:
                        break
                if not ready:
                    continue
                chunk = os.read(fd, 65536 if left is None else min(left, 65536))
                if not chunk:
                    break
                if left is not None:
                    left -= len(chunk)
                text = decoder.decode(chunk)
                if text:
                    self._sink(text)
            tail = decoder.decode(b"", final=True)
            if tail:
                self._sink(tail)
            self._stream.close()
        finally:
            self.caught_up.set()


def format_exit_line(code: int, leftover_names: list[str], run_id: str) -> str:
    """Format the deterministic last line every wrapped task prints, marked with its run."""
    unique = list(dict.fromkeys(leftover_names))
    count = f"{len(leftover_names)} processes left"
    suffix = f" and ended: {', '.join(unique)}" if unique else ""
    return f"{EXIT_LINE_PREFIX}{code} run={run_id} (body ended, {count}{suffix})"


def in_directory(cmd: list[str], rel_dir: str) -> list[str]:
    """Return `cmd` run from `rel_dir`, below the directory the runner starts a command in.

    The change of directory travels inside the command, so every backend and every runner image
    applies it. A runner without the directory exits `78` instead of running `cmd` elsewhere.
    """
    if not rel_dir:
        return cmd
    script = (
        'cd "./$1" 2>/dev/null || '
        '{ echo "dop-burst: directory $1 is not in the bundle" >&2; exit 78; }; '
        'shift; exec "$@"'
    )
    return ["sh", "-c", script, "sh", rel_dir, *cmd]


def parse_exit_line(line: str, run_id: str) -> int | None:
    """Extract the exit code from the exit line of one run.

    Args:
        line: One line of task output, without a log prefix.
        run_id: `BurstJobRequest.run_id`, which the wrapper of that run writes into its exit line.

    Returns:
        The exit code, or None for any other line, including the exit line of another run.
    """
    m = _EXIT_LINE_RE.match(line.strip())
    return int(m.group(1)) if m and m.group(2) == run_id else None


def spawn_exit_code(exc: OSError, cmd: list[str], cwd: Path, env: dict[str, str]) -> int | None:
    """The exit code a shell gives a command that cannot start: `127` not found, `126` not runnable.

    None means the failure is not the command's, such as a missing working directory.
    """
    if not cwd.is_dir():
        return None
    # An unreadable entry on `PATH` turns "not found" into a permission error
    if "/" not in cmd[0] and shutil.which(cmd[0], path=env.get("PATH")) is None:
        return 127
    if isinstance(exc, FileNotFoundError | NotADirectoryError):
        return 127
    if isinstance(exc, PermissionError) or exc.errno == errno.ENOEXEC:
        return 126
    return None


def find_marked_pids(mark: str, env_name: str = MARK_ENV) -> list[tuple[int, str]]:
    """Find live Linux PIDs carrying `<env_name>=<mark>` in `/proc/<pid>/environ`."""
    needle = f"{env_name}={mark}".encode()
    self_pid = os.getpid()
    found: list[tuple[int, str]] = []
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return found
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == self_pid:
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:
            continue
        if needle not in environ.split(b"\x00"):
            continue
        try:
            comm = (entry / "comm").read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            comm = str(pid)
        found.append((pid, comm))
    return found


def cleanup_marked_processes(mark: str, grace_seconds: float = 2.0) -> list[str]:
    """Terminate all leftover processes carrying `DOP_BURST_MARK=<mark>`."""
    initial = find_marked_pids(mark)
    if not initial:
        return []
    names = [comm for _, comm in initial]
    for pid, _ in initial:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    deadline = time.monotonic() + grace_seconds
    while time.monotonic() < deadline:
        if not find_marked_pids(mark):
            return names
        time.sleep(0.1)
    for pid, _ in find_marked_pids(mark):
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    return names


def run_wrapped_task(
    *,
    cmd: list[str],
    cwd: Path,
    artifacts_dir: Path,
    timeout_seconds: int,
    extra_env: dict[str, str] | None = None,
    tree_hash: str | None = None,
    echo_stdout: bool = True,
    on_log_flush: Callable[[Path], None] | None = None,
    flush_interval_seconds: float = 3.0,
    run_id: str = "",
) -> WrappedTaskResult:
    """Execute `cmd` in `cwd`, stream logs, clean up orphan processes, and write `run.json`."""
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    log_path = artifacts_dir / "log.txt"
    mark = f"{os.getpid()}.{uuid.uuid4().hex[:10]}"

    env = os.environ.copy()
    env.pop("CI", None)
    env[MARK_ENV] = mark
    env[ARTIFACTS_ENV] = str(artifacts_dir)
    env[DEDICATED_ENV] = "1"
    if extra_env:
        env.update(extra_env)

    started = time.monotonic()
    exit_code = 1
    stop_flush = threading.Event()

    def _flusher() -> None:
        if on_log_flush is None:
            return
        while not stop_flush.wait(flush_interval_seconds):
            try:
                on_log_flush(log_path)
            except Exception:
                pass

    flush_thread = threading.Thread(target=_flusher, daemon=True)
    if on_log_flush is not None:
        flush_thread.start()

    leftovers: list[str] = []
    try:
        with log_path.open("a", encoding="utf-8", buffering=1) as log_fh:
            open_line = False
            writing = threading.Lock()

            def _write(text: str) -> None:
                nonlocal open_line
                with writing:
                    if log_fh.closed:
                        return
                    open_line = not text.endswith("\n")
                    log_fh.write(text)
                    log_fh.flush()
                    if echo_stdout:
                        sys.stdout.write(text)
                        sys.stdout.flush()

            pump: OutputPump | None = None
            try:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(cwd),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            except OSError as exc:
                code = spawn_exit_code(exc, cmd, cwd, env)
                if code is None:
                    raise
                exit_code = code
                _write(f"burst: cannot run {cmd[0]}: {exc.strerror}\n")
            else:
                assert proc.stdout is not None
                pump = OutputPump(proc.stdout, _write)
                pump.start()

                try:
                    exit_code = proc.wait(timeout=timeout_seconds)
                except subprocess.TimeoutExpired:
                    exit_code = TIMEOUT_EXIT
                    try:
                        os.killpg(proc.pid, signal.SIGTERM)
                    except OSError:
                        proc.terminate()
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except OSError:
                            proc.kill()
                        proc.wait(timeout=2.0)

                leftovers = cleanup_marked_processes(mark)
                # The exit line follows the output of the command and precedes the wait for more,
                # which a process that dropped the mark can draw out.
                pump.command_ended(OUTPUT_GRACE_SECONDS)
                pump.caught_up.wait(timeout=1.0)

            line = format_exit_line(exit_code, leftovers, run_id)
            with writing:
                # The exit line starts on a line of its own, whatever the command printed last.
                start = "\n" if open_line else ""
                open_line = False
                log_fh.write(f"{start}{line}\n")
                log_fh.flush()
                if echo_stdout:
                    sys.stdout.write(f"{start}{line}\n")
                    sys.stdout.flush()
            if pump is not None:
                pump.join(timeout=OUTPUT_GRACE_SECONDS + 1.0)
    finally:
        stop_flush.set()
        if on_log_flush is not None:
            flush_thread.join(timeout=2.0)
            try:
                on_log_flush(log_path)
            except Exception:
                pass

    duration = round(time.monotonic() - started, 3)
    run_json_path = artifacts_dir / "run.json"
    existing_meta: dict[str, object] = {}
    if run_json_path.is_file():
        try:
            loaded = json.loads(run_json_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing_meta = loaded
        except Exception:
            existing_meta = {}
    run_meta = {
        **existing_meta,
        "exit_code": exit_code,
        "duration_seconds": duration,
        "tree": tree_hash if tree_hash is not None else existing_meta.get("tree"),
        "leftover_processes": leftovers,
    }
    run_json_path.write_text(
        json.dumps(run_meta, indent=2) + "\n",
        encoding="utf-8",
    )
    return WrappedTaskResult(
        exit_code=exit_code,
        duration_seconds=duration,
        leftover_processes=leftovers,
        exit_line=format_exit_line(exit_code, leftovers, run_id),
    )


def build_wrapper_script() -> str:
    """Return a standalone Python 3 script for workspace unpack and wrapped task execution."""
    return '''#!/usr/bin/env python3
"""Standalone dop-burst runner helper (Python 3 stdlib only)."""
from __future__ import annotations

import codecs
import errno
import fcntl
import json
import os
import select
import shutil
import signal
import subprocess
import sys
import tarfile
import termios
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import IO

MARK_ENV = "DOP_BURST_MARK"
ARTIFACTS_ENV = "DOP_BURST_ARTIFACTS"
DEDICATED_ENV = "DOP_BURST_DEDICATED"
EXIT_LINE_PREFIX = "burst: exit="
TIMEOUT_EXIT = 124
OUTPUT_GRACE_SECONDS = 2.0

''' + inspect.getsource(OutputPump) + '''

def format_exit_line(code: int, names: list[str], run_id: str) -> str:
    unique = list(dict.fromkeys(names))
    count = f"{len(names)} processes left"
    suffix = f" and ended: {', '.join(unique)}" if unique else ""
    return f"{EXIT_LINE_PREFIX}{code} run={run_id} (body ended, {count}{suffix})"


def find_marked_pids(mark: str) -> list[tuple[int, str]]:
    needle = f"{MARK_ENV}={mark}".encode()
    self_pid = os.getpid()
    found: list[tuple[int, str]] = []
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return found
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == self_pid:
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:
            continue
        if needle not in environ.split(b"\\x00"):
            continue
        try:
            comm = (entry / "comm").read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            comm = str(pid)
        found.append((pid, comm))
    return found


def cleanup_marked(mark: str, grace: float = 2.0) -> list[str]:
    initial = find_marked_pids(mark)
    if not initial:
        return []
    names = [c for _, c in initial]
    for pid, _ in initial:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    deadline = time.monotonic() + grace
    while time.monotonic() < deadline:
        if not find_marked_pids(mark):
            return names
        time.sleep(0.1)
    for pid, _ in find_marked_pids(mark):
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    return names


def spawn_exit_code(exc: OSError, cmd: list[str], cwd: Path, env: dict[str, str]) -> int | None:
    if not cwd.is_dir():
        return None
    # An unreadable entry on `PATH` turns "not found" into a permission error
    if "/" not in cmd[0] and shutil.which(cmd[0], path=env.get("PATH")) is None:
        return 127
    if isinstance(exc, FileNotFoundError | NotADirectoryError):
        return 127
    if isinstance(exc, PermissionError) or exc.errno == errno.ENOEXEC:
        return 126
    return None


def group_exists(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def end_group(proc: subprocess.Popen, grace: float = 2.0) -> None:
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except OSError:
        proc.terminate()
    deadline = time.monotonic() + grace
    while time.monotonic() < deadline:
        proc.poll()  # an unreaped leader would keep the group alive
        if not group_exists(proc.pid):
            return
        time.sleep(0.05)
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except OSError:
        proc.kill()
    proc.wait(timeout=2.0)


def safe_extract(archive: Path, dest: Path) -> None:
    dest_resolved = dest.resolve()
    with tarfile.open(archive, "r:gz") as tar:
        members = tar.getmembers()
        for m in members:
            target = (dest_resolved / m.name).resolve()
            if target != dest_resolved and dest_resolved not in target.parents:
                raise RuntimeError(f"unsafe tar path: {m.name}")
            if m.issym():
                link_t = (target.parent / m.linkname).resolve()
                if link_t != dest_resolved and dest_resolved not in link_t.parents:
                    raise RuntimeError(f"unsafe symlink: {m.name}")
        tar.extractall(path=dest_resolved, members=members, filter="tar")


def unpack_workspace(
    work_dir: Path,
    artifacts_dir: Path,
    base_archive: Path | None,
    overlay_archive: Path | None,
    deleted_paths: list[str],
    expected_tree: str,
) -> str:
    work_dir.mkdir(parents=True, exist_ok=True)
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    if base_archive and base_archive.is_file():
        safe_extract(base_archive, work_dir)
    dest_resolved = work_dir.resolve()
    for rel in deleted_paths:
        target = (dest_resolved / rel).resolve()
        if target == dest_resolved or dest_resolved not in target.parents:
            raise RuntimeError(f"unsafe delete path: {rel}")
        if target.is_symlink() or target.is_file():
            target.unlink(missing_ok=True)
        elif target.is_dir():
            shutil.rmtree(target, ignore_errors=True)
    if overlay_archive and overlay_archive.is_file():
        safe_extract(overlay_archive, work_dir)
    git_env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    subprocess.run(["git", "init", "-q"], cwd=str(work_dir), env=git_env, check=True)
    subprocess.run(["git", "add", "-A"], cwd=str(work_dir), env=git_env, check=True)
    subprocess.run(
        ["git", "rm", "-r", "-q", "--cached", "--ignore-unmatch", "--", ".rwx"],
        cwd=str(work_dir),
        env=git_env,
        check=False,
    )
    actual = subprocess.check_output(
        ["git", "write-tree"], cwd=str(work_dir), env=git_env, text=True
    ).strip()
    (artifacts_dir / "tree.txt").write_text(f"{actual}\\n", encoding="utf-8")
    if expected_tree and actual != expected_tree:
        raise RuntimeError(f"tree mismatch: expected {expected_tree}, got {actual}")
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=dop-burst",
            "-c",
            "user.email=burst@dop.local",
            "commit",
            "-q",
            "-m",
            "dop-burst snapshot",
            "--allow-empty",
        ],
        cwd=str(work_dir),
        env=git_env,
        check=True,
    )
    return actual


def run_prepare_cmd(cmd: list[str], cwd: Path, extra_env: dict[str, str] | None = None) -> None:
    if not cmd:
        return
    env = os.environ.copy()
    env.pop("CI", None)
    if extra_env:
        env.update(extra_env)
    proc = subprocess.run(cmd, cwd=str(cwd), env=env, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"prepare_cmd failed with exit code {proc.returncode}")


def run_task(
    *,
    cmd: list[str],
    cwd: Path,
    artifacts_dir: Path,
    timeout_seconds: int,
    extra_env: dict[str, str],
    tree_hash: str,
    run_id: str,
    on_flush=None,
) -> dict[str, object]:
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    log_path = artifacts_dir / "log.txt"
    mark = f"{os.getpid()}.{uuid.uuid4().hex[:10]}"
    env = os.environ.copy()
    env.pop("CI", None)
    env[MARK_ENV] = mark
    env[ARTIFACTS_ENV] = str(artifacts_dir)
    env[DEDICATED_ENV] = "1"
    env.update(extra_env)

    started = time.monotonic()
    exit_code = 1
    leftovers: list[str] = []
    stop_flush = threading.Event()

    def _flusher() -> None:
        if on_flush is None:
            return
        while not stop_flush.wait(3.0):
            try:
                on_flush(log_path)
            except Exception:
                pass

    t_flush = threading.Thread(target=_flusher, daemon=True)
    if on_flush is not None:
        t_flush.start()

    # A cancel reaches this process only; the command leads a session of its own.
    cancelled = threading.Event()
    on_main = threading.current_thread() is threading.main_thread()
    previous = signal.getsignal(signal.SIGTERM) or signal.SIG_DFL
    if on_main:
        signal.signal(signal.SIGTERM, lambda *_: cancelled.set())

    try:
        with log_path.open("a", encoding="utf-8", buffering=1) as lf:
            open_line = False
            writing = threading.Lock()

            def _write(text: str) -> None:
                nonlocal open_line
                with writing:
                    if lf.closed:
                        return
                    open_line = not text.endswith("\\n")
                    lf.write(text)
                    lf.flush()
                    sys.stdout.write(text)
                    sys.stdout.flush()

            pump: OutputPump | None = None
            try:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(cwd),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            except OSError as exc:
                code = spawn_exit_code(exc, cmd, cwd, env)
                if code is None:
                    raise
                exit_code = code
                _write(f"burst: cannot run {cmd[0]}: {exc.strerror}\\n")
            else:
                assert proc.stdout is not None
                pump = OutputPump(proc.stdout, _write)
                pump.start()
                deadline = started + timeout_seconds
                while proc.poll() is None and not cancelled.is_set():
                    if time.monotonic() >= deadline:
                        break
                    time.sleep(0.05)
                if cancelled.is_set():
                    end_group(proc)
                    cleanup_marked(mark)
                    pump.command_ended(OUTPUT_GRACE_SECONDS)
                    pump.join(timeout=OUTPUT_GRACE_SECONDS + 1.0)
                    # A cancelled command has no verdict, so none is written.
                    raise SystemExit(128 + signal.SIGTERM)
                if proc.poll() is None:
                    exit_code = TIMEOUT_EXIT
                    end_group(proc)
                else:
                    exit_code = proc.returncode
                leftovers = cleanup_marked(mark)
                # The command is over, so `SIGTERM` may end a wrapper that hangs from here on.
                if on_main:
                    signal.signal(signal.SIGTERM, previous)
                # The exit line follows the output of the command and precedes the wait for more,
                # which a process that dropped the mark can draw out.
                pump.command_ended(OUTPUT_GRACE_SECONDS)
                pump.caught_up.wait(timeout=1.0)

            line = format_exit_line(exit_code, leftovers, run_id)
            with writing:
                start = "\\n" if open_line else ""
                open_line = False
                lf.write(f"{start}{line}\\n")
                lf.flush()
                sys.stdout.write(f"{start}{line}\\n")
                sys.stdout.flush()
            if pump is not None:
                pump.join(timeout=OUTPUT_GRACE_SECONDS + 1.0)
    finally:
        if on_main:
            signal.signal(signal.SIGTERM, previous)
        stop_flush.set()
        if on_flush is not None:
            t_flush.join(timeout=2.0)
            try:
                on_flush(log_path)
            except Exception:
                pass

    duration = round(time.monotonic() - started, 3)
    run_json_path = artifacts_dir / "run.json"
    existing_meta: dict[str, object] = {}
    if run_json_path.is_file():
        try:
            loaded = json.loads(run_json_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing_meta = loaded
        except Exception:
            existing_meta = {}
    meta = {
        **existing_meta,
        "exit_code": exit_code,
        "duration_seconds": duration,
        "tree": tree_hash if tree_hash else existing_meta.get("tree"),
        "leftover_processes": leftovers,
    }
    run_json_path.write_text(json.dumps(meta, indent=2) + "\\n", encoding="utf-8")
    return meta
'''
