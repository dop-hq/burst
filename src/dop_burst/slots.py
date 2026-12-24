"""Local worker slot scheduler (flock), active run registry, marks, history, and pruning."""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import statistics
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

SHORT_FIRST_SECONDS = 600.0
RECENT_HISTORY_RUNS = 10
HISTORY_JSONL_FILE = "runs-history.jsonl"


class ActiveRun(BaseModel):
    """One live burst or local run recorded in `~/.cache/dop/burst/runs/<run_id>.json`."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    pid: int
    mode: Literal["local", "remote"]
    cmd: list[str]
    cwd: str
    started_at: float
    workers: int = 1
    target: str | None = None
    backend: str | None = None
    execution_id: str | None = None
    url: str | None = None
    estimated_cost_usd: float = 0.0
    state: Literal["waiting", "running"] = "running"
    label: str = ""
    task_id: str | None = None
    branch: str | None = None
    route_reason: str | None = None
    workers_needed: int = 1
    budget: int = 5
    run_started_at: float | None = None
    wait_until: float | None = None
    log_path: str | None = None
    commit_run: bool = False
    phase: str = ""
    group: str = ""
    expected_seconds: float | None = None
    progress: dict[str, Any] | None = None


class FinishedRun(BaseModel):
    """Summary of one completed local or remote run appended to `runs-history.jsonl`."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    pid: int
    mode: Literal["local", "remote"]
    label: str = ""
    task_id: str | None = None
    branch: str | None = None
    cwd: str
    cmd: list[str]
    started_at: float
    run_started_at: float | None = None
    ended_at: float
    waited_seconds: float = 0.0
    duration_seconds: float = 0.0
    workers: int = 0
    target: str | None = None
    backend: str | None = None
    route_reason: str | None = None
    cost_usd: float = 0.0
    exit_code: int
    url: str | None = None
    log_path: str | None = None
    commit_run: bool = False
    error: str = ""
    group: str = ""
    # What a comparison across targets needs, beside `label`, `cmd` and `duration_seconds`.
    tree: str = ""
    cpus: int | None = None
    memory_gib: int | None = None
    command_seconds: float | None = None
    progress: dict[str, Any] | None = None


class SlotWaitTimeout(RuntimeError):
    """Raised when local worker slots do not free before the wait deadline."""


class SlotLost(RuntimeError):
    """Raised when the slots a run saw free are gone and the run now takes another route."""


class SlotPushRequested(RuntimeError):
    """Raised when an operator pushes a waiting run to a remote backend."""

    def __init__(self, force: bool = False) -> None:
        super().__init__("push to remote requested")
        self.force = force


@dataclass
class SlotGrant:
    """Held `flock` file descriptors for one or more local worker units."""

    slot_dir: Path
    indices: list[int]
    fds: list[int]
    released: bool = False

    @property
    def units(self) -> int:
        return len(self.indices)

    def release(self) -> None:
        if self.released:
            return
        self.released = True
        for idx in self.indices:
            _unit_path(self.slot_dir, idx).with_suffix(".lock.holder").unlink(missing_ok=True)
            _unit_path(self.slot_dir, idx).with_suffix(".lock.ends").unlink(missing_ok=True)
        for fd in self.fds:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass
        self.fds.clear()


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def runs_dir(cache_dir: Path) -> Path:
    return cache_dir / "runs"


def slots_dir(cache_dir: Path) -> Path:
    return cache_dir / "slots"


def waits_dir(cache_dir: Path) -> Path:
    return slots_dir(cache_dir) / "waits"


def logs_dir(cache_dir: Path) -> Path:
    return cache_dir / "logs"


def _unit_path(directory: Path, index: int) -> Path:
    return directory / f"unit-{index}.lock"


def register_active_run(cache_dir: Path, run: ActiveRun) -> Path:
    """Persist an active run note and return its path."""
    directory = runs_dir(cache_dir)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{run.run_id}.json"
    # A reader must never see half a note: it would drop the run from what is in flight.
    update_active_run(path, run)
    return path


def update_active_run(path: Path, run: ActiveRun) -> None:
    """Rewrite an active run note atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(run.model_dump_json(indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def unregister_active_run(path: Path) -> None:
    """Remove an active run note and unanswered companion mark files."""
    path.unlink(missing_ok=True)
    run_id = path.stem
    (path.parent / f"{run_id}.cancel").unlink(missing_ok=True)
    remote_mark = path.parent / f"{run_id}.remote"
    if remote_mark.is_file():
        try:
            data = json.loads(remote_mark.read_text(encoding="utf-8"))
            if "answer" not in data:
                remote_mark.unlink(missing_ok=True)
        except Exception:
            remote_mark.unlink(missing_ok=True)


def list_active_runs(cache_dir: Path) -> list[ActiveRun]:
    """Return all currently live active runs, pruning stale notes for dead PIDs."""
    directory = runs_dir(cache_dir)
    if not directory.is_dir():
        return []
    live: list[ActiveRun] = []
    for file in sorted(directory.glob("*.json")):
        try:
            run = ActiveRun.model_validate_json(file.read_text(encoding="utf-8"))
        except Exception:
            file.unlink(missing_ok=True)
            continue
        if not _pid_alive(run.pid):
            unregister_active_run(file)
            continue
        live.append(run)
    return live


def find_live_run(cache_dir: Path, identifier: str) -> ActiveRun | None:
    """Find a live run by `run_id`, `execution_id`, or decimal `pid`."""
    runs = list_active_runs(cache_dir)
    for r in runs:
        if r.run_id == identifier or r.execution_id == identifier:
            return r
    if identifier.isdigit():
        pid = int(identifier)
        for r in runs:
            if r.pid == pid:
                return r
    return None


def cancel_mark_path(cache_dir: Path, run_id: str) -> Path:
    return runs_dir(cache_dir) / f"{run_id}.cancel"


def write_cancel_mark(cache_dir: Path, run_id: str, reason: str = "") -> Path:
    path = cancel_mark_path(cache_dir, run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"reason": reason, "at": time.time()}, indent=2) + "\n",
        encoding="utf-8",
    )
    return path


def read_cancel_mark(cache_dir: Path, run_id: str) -> str | None:
    """Return cancel reason string if a cancel mark exists for `run_id`, else None."""
    path = cancel_mark_path(cache_dir, run_id)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return str(data.get("reason", ""))
    except Exception:
        return ""


def clear_cancel_mark(cache_dir: Path, run_id: str) -> None:
    cancel_mark_path(cache_dir, run_id).unlink(missing_ok=True)


def push_mark_path(cache_dir: Path, run_id: str) -> Path:
    return runs_dir(cache_dir) / f"{run_id}.remote"


def write_push_mark(cache_dir: Path, run_id: str, *, force: bool = False) -> Path:
    path = push_mark_path(cache_dir, run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"at": time.time(), "force": force}, indent=2) + "\n",
        encoding="utf-8",
    )
    return path


def read_push_mark(cache_dir: Path, run_id: str) -> dict[str, Any] | None:
    path = push_mark_path(cache_dir, run_id)
    if not path.is_file():
        return None
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else None
    except Exception:
        return None


def answer_push_mark(
    cache_dir: Path,
    run_id: str,
    *,
    answer: Literal["remote", "local"],
    reason: str = "",
) -> None:
    current = read_push_mark(cache_dir, run_id)
    if current is None:
        return
    path = push_mark_path(cache_dir, run_id)
    path.write_text(
        json.dumps({**current, "answer": answer, "reason": reason}, indent=2) + "\n",
        encoding="utf-8",
    )


def clear_push_mark(cache_dir: Path, run_id: str) -> None:
    push_mark_path(cache_dir, run_id).unlink(missing_ok=True)


def _try_flock_fd(lock_file: Path) -> int | None:
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_file), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except BlockingIOError:
        os.close(fd)
        return None
    except OSError:
        os.close(fd)
        return None


def _is_unit_locked(lock_file: Path) -> bool:
    fd = _try_flock_fd(lock_file)
    if fd is None:
        return True
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)
    return False


def wait_notes(cache_dir: Path) -> list[dict[str, Any]]:
    """Return active waiting-queue notes ordered oldest-first, pruning dead PIDs."""
    directory = waits_dir(cache_dir)
    if not directory.is_dir():
        return []
    notes: list[dict[str, Any]] = []
    for file in directory.glob("*.json"):
        try:
            note = json.loads(file.read_text(encoding="utf-8"))
        except Exception:
            file.unlink(missing_ok=True)
            continue
        pid = int(note.get("pid", 0))
        if not _pid_alive(pid):
            file.unlink(missing_ok=True)
            continue
        notes.append(note)
    notes.sort(key=lambda n: (float(n.get("since", 0.0)), str(n.get("run_id", ""))))
    return notes


def kept_from(
    notes: list[dict[str, Any]],
    me_id: str | None,
    me_since: float,
    me_keep_from: float | None,
    now: float,
) -> list[int]:
    """Return needs of keeping runs that precede `me`, oldest first."""
    keeping = me_keep_from is not None and me_keep_from <= now
    result: list[int] = []
    for note in notes:
        nid = str(note.get("run_id", ""))
        if me_id is not None and nid == me_id:
            continue
        kf = note.get("keep_from")
        if kf is None or float(kf) > now:
            continue
        nsince = float(note.get("since", 0.0))
        if not keeping or nsince < me_since or (nsince == me_since and nid < (me_id or "")):
            result.append(int(note.get("need", 1)))
    return result


def open_units(
    *,
    free: int,
    kept: list[int],
    ends: list[float | None],
    expect_s: float | None,
    now: float,
) -> int:
    """Compute how many free units a run may take, allowing non-delaying backfill."""
    if not kept:
        return free
    backfills = (
        kept[0] > free
        and expect_s is not None
        and bool(ends)
        and all(e is not None and e > now for e in ends)
        and (now + expect_s) <= min(e for e in ends if e is not None)
    )
    if backfills:
        return free
    return max(0, free - sum(kept))


def _held_unit_ends(directory: Path, budget: int, free_indices: list[int]) -> list[float | None]:
    free_set = set(free_indices)
    out: list[float | None] = []
    for idx in range(budget):
        if idx in free_set:
            continue
        ends_file = _unit_path(directory, idx).with_suffix(".lock.ends")
        try:
            data = json.loads(ends_file.read_text(encoding="utf-8"))
            val = data.get("ends_at")
            out.append(float(val) if isinstance(val, int | float) else None)
        except Exception:
            out.append(None)
    return out


def unit_holders(cache_dir: Path, budget: int) -> list[str]:
    """Return unique holder labels for locked worker units."""
    directory = slots_dir(cache_dir)
    if not directory.is_dir():
        return []
    seen: list[str] = []
    for idx in range(budget):
        uf = _unit_path(directory, idx)
        if not _is_unit_locked(uf):
            continue
        hfile = uf.with_suffix(".lock.holder")
        try:
            label = hfile.read_text(encoding="utf-8").strip()
        except OSError:
            label = f"unit-{idx}"
        if label and label not in seen:
            seen.append(label)
    return seen


def free_local_workers(cache_dir: Path, budget: int, *, exclude_pid: int | None = None) -> int:
    """Number of free local worker slots out of `budget`."""
    directory = slots_dir(cache_dir)
    flock_locked = 0
    if directory.is_dir():
        for idx in range(budget):
            uf = _unit_path(directory, idx)
            if uf.exists() and _is_unit_locked(uf):
                flock_locked += 1
    if flock_locked > 0:
        return max(0, budget - flock_locked)
    held = sum(
        r.workers
        for r in list_active_runs(cache_dir)
        if r.mode == "local"
        and r.state == "running"
        and (exclude_pid is None or r.pid != exclude_pid)
    )
    return max(0, budget - held)


def workers_busy(
    cache_dir: Path,
    budget: int,
    need: int,
    *,
    label: str = "",
    expect_s: float | None = None,
    exclude_pid: int | None = None,
    exclude_run_id: str | None = None,
) -> tuple[bool, int]:
    """Return `(busy, free_count)` from held units, waiting reservations, and same-label queue."""
    directory = slots_dir(cache_dir)
    directory.mkdir(parents=True, exist_ok=True)
    now = time.time()
    free_indices = [idx for idx in range(budget) if not _is_unit_locked(_unit_path(directory, idx))]
    if len(free_indices) == budget:
        # Also honor legacy ActiveRun local notes without flock descriptors
        active_held = sum(
            r.workers
            for r in list_active_runs(cache_dir)
            if r.mode == "local"
            and r.state == "running"
            and (exclude_pid is None or r.pid != exclude_pid)
        )
        effective_free = max(0, budget - active_held)
    else:
        effective_free = len(free_indices)
    notes = [n for n in wait_notes(cache_dir) if str(n.get("run_id", "")) != exclude_run_id]
    kept = kept_from(notes, None, now, None, now)
    ends = _held_unit_ends(directory, budget, free_indices)
    open_count = open_units(free=effective_free, kept=kept, ends=ends, expect_s=expect_s, now=now)
    ahead = bool(label) and any(str(n.get("label", "")) == label for n in notes)
    want = max(1, min(need, budget))
    return (open_count < want or ahead), effective_free


def acquire_local_slots(
    cache_dir: Path,
    *,
    run_id: str,
    label: str,
    budget: int,
    need: int,
    min_need: int | None = None,
    wait_timeout_s: float = 3600.0,
    poll_s: float = 0.5,
    expect_s: float | None = None,
    check_cancel: Callable[[], bool] | None = None,
    on_push_request: Callable[[bool], bool] | None = None,
    on_wait_log: Callable[[str], None] | None = None,
    on_slot_lost: Callable[[], bool] | None = None,
) -> SlotGrant:
    """Acquire local worker slots with large-run reservation, backfill, cancel, and push support.

    `on_slot_lost` is called once, when the first look at the slots grants none; `True` from it
    ends the wait with `SlotLost`.
    """
    directory = slots_dir(cache_dir)
    directory.mkdir(parents=True, exist_ok=True)
    wdir = waits_dir(cache_dir)
    wdir.mkdir(parents=True, exist_ok=True)

    want = max(1, min(need, budget))
    fewest = max(1, min(min_need if min_need is not None else want, want))
    now_start = time.time()
    deadline = time.monotonic() + max(0.0, wait_timeout_s)
    keep_from = (
        now_start + min(SHORT_FIRST_SECONDS, wait_timeout_s / 2.0) if want > fewest else None
    )
    note_file = wdir / f"{run_id}.json"
    admit_file = directory / "admit.lock"
    announced = False

    def _write_note() -> None:
        # Replaced in one step: a reader drops a note it can only read half of.
        tmp = note_file.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "pid": os.getpid(),
                    "label": label,
                    "need": want,
                    "min_need": fewest,
                    "since": now_start,
                    "keep_from": keep_from,
                }
            )
            + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, note_file)

    try:
        while True:
            if check_cancel is not None and check_cancel():
                raise SlotWaitTimeout("cancelled while waiting for slots")

            push = read_push_mark(cache_dir, run_id)
            if push is not None and "answer" not in push and on_push_request is not None:
                if on_push_request(bool(push.get("force", False))):
                    raise SlotPushRequested(force=bool(push.get("force", False)))

            _write_note()
            lost = False
            admit_fd = _try_flock_fd(admit_file)
            if admit_fd is not None:
                try:
                    now = time.time()
                    free_indices = [
                        idx
                        for idx in range(budget)
                        if not _is_unit_locked(_unit_path(directory, idx))
                    ]
                    notes = wait_notes(cache_dir)
                    kept = kept_from(notes, run_id, now_start, keep_from, now)
                    ends = _held_unit_ends(directory, budget, free_indices)
                    open_count = open_units(
                        free=len(free_indices),
                        kept=kept,
                        ends=ends,
                        expect_s=expect_s,
                        now=now,
                    )
                    take_n = want if open_count >= want else (fewest if open_count >= fewest else 0)
                    if take_n > 0:
                        taken_idx: list[int] = []
                        taken_fds: list[int] = []
                        for idx in free_indices[:take_n]:
                            uf = _unit_path(directory, idx)
                            fd = _try_flock_fd(uf)
                            if fd is None:
                                continue
                            taken_idx.append(idx)
                            taken_fds.append(fd)
                            uf.with_suffix(".lock.holder").write_text(
                                f"{label or 'run'} (pid {os.getpid()})\n",
                                encoding="utf-8",
                            )
                            uf.with_suffix(".lock.ends").write_text(
                                json.dumps(
                                    {
                                        "ends_at": (now + expect_s)
                                        if expect_s is not None
                                        else None
                                    }
                                )
                                + "\n",
                                encoding="utf-8",
                            )
                        if len(taken_idx) == take_n:
                            return SlotGrant(slot_dir=directory, indices=taken_idx, fds=taken_fds)
                        SlotGrant(slot_dir=directory, indices=taken_idx, fds=taken_fds).release()
                    lost = True
                finally:
                    try:
                        fcntl.flock(admit_fd, fcntl.LOCK_UN)
                    finally:
                        os.close(admit_fd)

            # Outside the admission lock: deciding a route may take seconds.
            if lost and on_slot_lost is not None:
                slot_lost, on_slot_lost = on_slot_lost, None
                if slot_lost():
                    raise SlotLost("free worker slots taken by another run")

            if not announced and on_wait_log is not None:
                announced = True
                holders = unit_holders(cache_dir, budget)
                free_now = len(
                    [
                        idx
                        for idx in range(budget)
                        if not _is_unit_locked(_unit_path(directory, idx))
                    ]
                )
                holder_txt = "; ".join(holders) or "nobody"
                on_wait_log(
                    f"burst: waiting for {want} workers ({free_now} free of {budget}), "
                    f"held by {holder_txt}; gives up after {wait_timeout_s / 60.0:.0f} min\n"
                )

            if time.monotonic() >= deadline:
                raise SlotWaitTimeout(
                    f"no worker slot free in {wait_timeout_s / 60.0:.0f} min (exit=76)"
                )
            time.sleep(min(poll_s, max(0.05, deadline - time.monotonic())))
    finally:
        note_file.unlink(missing_ok=True)


def in_flight_cost_usd(
    cache_dir: Path,
    *,
    target: str | None = None,
    exclude_run_id: str | None = None,
) -> float:
    """Sum of estimated USD for all currently live remote runs."""
    return round(
        sum(
            r.estimated_cost_usd
            for r in list_active_runs(cache_dir)
            if r.mode == "remote"
            and (target is None or r.target == target)
            and (exclude_run_id is None or r.run_id != exclude_run_id)
        ),
        6,
    )


def history_path(cache_dir: Path) -> Path:
    return cache_dir / "history.json"


def runs_history_path(cache_dir: Path) -> Path:
    return cache_dir / HISTORY_JSONL_FILE


def record_finished_run(cache_dir: Path, entry: FinishedRun) -> None:
    """Append a finished run record to `runs-history.jsonl` under an exclusive lock."""
    path = runs_history_path(cache_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    line = entry.model_dump_json() + "\n"
    with path.open("a", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            fh.write(line)
            fh.flush()
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def read_finished_runs(cache_dir: Path, *, limit: int = 200) -> list[FinishedRun]:
    """Read the last `limit` finished run records, newest first."""
    path = runs_history_path(cache_dir)
    if not path.is_file():
        return []
    entries: list[FinishedRun] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            entries.append(FinishedRun.model_validate_json(raw))
        except Exception:
            continue
    if limit > 0:
        entries = entries[-limit:]
    entries.reverse()
    return entries


def find_finished_run(cache_dir: Path, identifier: str) -> FinishedRun | None:
    """Find the most recent finished run by `run_id` or decimal `pid`."""
    entries = read_finished_runs(cache_dir, limit=500)
    for entry in entries:
        if entry.run_id == identifier:
            return entry
    if identifier.isdigit():
        pid = int(identifier)
        for entry in entries:
            if entry.pid == pid:
                return entry
    return None


def _history_key(
    repo_id: str,
    cmd: list[str],
    place: Literal["local", "remote"],
    label: str | None = None,
) -> str:
    if label:
        return f"{repo_id}::{place}::label:{label}"
    joined = " ".join(cmd[:6])
    return f"{repo_id}::{place}::{joined}"


def read_expected_seconds(
    cache_dir: Path,
    repo_id: str,
    cmd: list[str],
    place: Literal["local", "remote"],
    *,
    label: str | None = None,
    files_count: int | None = None,
) -> float | None:
    """Read expected wall time using a rolling median (scaled by `files_count` when given)."""
    path = history_path(cache_dir)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    entry = data.get(_history_key(repo_id, cmd, place, label))
    if not isinstance(entry, dict) and label:
        entry = data.get(_history_key(repo_id, cmd, place, None))
    if not isinstance(entry, dict):
        return None

    samples = entry.get("samples")
    if isinstance(samples, list) and samples:
        if files_count is not None and files_count > 0:
            per_file = [
                float(s["wall_seconds"]) / int(s["files"])
                for s in samples[-RECENT_HISTORY_RUNS:]
                if isinstance(s, dict)
                and isinstance(s.get("wall_seconds"), int | float)
                and float(s["wall_seconds"]) > 0
                and isinstance(s.get("files"), int)
                and int(s["files"]) > 0
            ]
            if per_file:
                return float(files_count) * float(statistics.median(per_file))
        else:
            matching = [
                float(s["wall_seconds"])
                for s in samples[-RECENT_HISTORY_RUNS:]
                if isinstance(s, dict)
                and isinstance(s.get("wall_seconds"), int | float)
                and float(s["wall_seconds"]) > 0
                and s.get("files") == files_count
            ]
            if matching:
                return float(statistics.median(matching))

    if isinstance(entry.get("wall_seconds"), int | float):
        return float(entry["wall_seconds"])
    return None


def record_wall_seconds(
    cache_dir: Path,
    repo_id: str,
    cmd: list[str],
    place: Literal["local", "remote"],
    wall_seconds: float,
    *,
    label: str | None = None,
    files_count: int | None = None,
) -> None:
    """Record wall time (and optional `files_count`) under an exclusive lock."""
    path = history_path(cache_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(".lock")
    with lock_path.open("a", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            data: dict[str, Any] = {}
            if path.is_file():
                try:
                    loaded = json.loads(path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        data = loaded
                except Exception:
                    data = {}
            keys = [_history_key(repo_id, cmd, place, None)]
            if label:
                keys.append(_history_key(repo_id, cmd, place, label))
            now_ts = round(time.time(), 2)
            for key in keys:
                prev = data.get(key)
                samples: list[dict[str, Any]] = []
                if isinstance(prev, dict) and isinstance(prev.get("samples"), list):
                    samples = list(prev["samples"])
                samples.append(
                    {
                        "wall_seconds": round(wall_seconds, 2),
                        "files": files_count,
                        "updated_at": now_ts,
                    }
                )
                data[key] = {
                    "wall_seconds": round(wall_seconds, 2),
                    "updated_at": now_ts,
                    "samples": samples[-RECENT_HISTORY_RUNS:],
                }
            path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def prune_burst_cache(
    cache_dir: Path,
    *,
    days: int = 14,
    dry_run: bool = False,
    now: float | None = None,
) -> dict[str, Any]:
    """Remove old cached run logs and remote records older than `days`."""
    ref = now if now is not None else time.time()
    cutoff = ref - days * 86_400.0
    removed: list[str] = []
    freed_bytes = 0

    def _entry_size(p: Path) -> int:
        if p.is_file():
            return p.stat().st_size
        total = 0
        for child in p.rglob("*"):
            if child.is_file():
                total += child.stat().st_size
        return total

    for subdir in (logs_dir(cache_dir), cache_dir / "remote-records"):
        if not subdir.is_dir():
            continue
        for item in sorted(subdir.iterdir()):
            try:
                mtime = item.stat().st_mtime
            except OSError:
                continue
            if mtime >= cutoff:
                continue
            freed_bytes += _entry_size(item)
            removed.append(str(item))
            if not dry_run:
                if item.is_dir():
                    shutil.rmtree(item, ignore_errors=True)
                else:
                    item.unlink(missing_ok=True)

    return {
        "cache_dir": str(cache_dir),
        "days": days,
        "dry_run": dry_run,
        "removed_count": len(removed),
        "freed_bytes": freed_bytes,
        "removed": removed,
    }
