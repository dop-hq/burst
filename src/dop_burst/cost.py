"""Cost ledger, 3-tier spend brake (day/week/month), and dop flow exec metadata export."""

from __future__ import annotations

import fcntl
import json
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict

from dop_burst.policy import CostLimits

CACHE_DIR_ENV = "DOP_BURST_CACHE_DIR"
EXEC_META_FILE_ENV = "DOP_EXEC_META_FILE"


def burst_cache_dir(env: dict[str, str] | None = None) -> Path:
    """Return the local cache directory for dop-burst state (`~/.cache/dop/burst`)."""
    e = env if env is not None else dict(os.environ)
    override = e.get(CACHE_DIR_ENV)
    if override:
        return Path(override).expanduser()
    return Path.home() / ".cache" / "dop" / "burst"


class CostEntry(BaseModel):
    """One ended remote run recorded in `cost.jsonl`."""

    model_config = ConfigDict(extra="forbid")

    timestamp: str
    run_id: str
    target: str
    backend: str
    cost_usd: float
    duration_seconds: float
    cpus: int
    memory_gib: int
    exit_code: int


class CostSummary(BaseModel):
    """Aggregated spend for a target (or all targets) across day, week, month, and in-flight."""

    model_config = ConfigDict(extra="forbid")

    day_usd: float = 0.0
    week_usd: float = 0.0
    month_usd: float = 0.0
    in_flight_usd: float = 0.0


def ledger_path(cache_dir: Path) -> Path:
    return cache_dir / "cost.jsonl"


@contextmanager
def brake_lock(cache_dir: Path) -> Iterator[None]:
    """Hold the lock under which one run at a time passes the cost brake and registers."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    # Closing the file releases the lock.
    with (cache_dir / "brake.lock").open("a", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        yield


def record_cost(cache_dir: Path, entry: CostEntry) -> None:
    """Append `entry` to `cost.jsonl` under an exclusive file lock."""
    path = ledger_path(cache_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    line = entry.model_dump_json() + "\n"
    with path.open("a", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            fh.write(line)
            fh.flush()
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


# Unreadable lines already named, since a status stream reads the ledger again and again
_warned: set[tuple[Path, int, bytes]] = set()


def _warn_unreadable(path: Path, number: int, raw: bytes) -> None:
    if (path, number, raw) not in _warned:
        _warned.add((path, number, raw))
        with suppress(OSError, ValueError):
            sys.stderr.write(f"burst: warning: skipping unreadable line {number} of {path}\n")


def read_cost_entries(cache_dir: Path) -> list[CostEntry]:
    """Read all valid entries from `cost.jsonl`, naming each unreadable line on `stderr` once."""
    path = ledger_path(cache_dir)
    if not path.is_file():
        return []
    entries: list[CostEntry] = []
    # Bytes, so that a line that is no UTF-8 spoils only itself
    for number, raw in enumerate(path.read_bytes().split(b"\n"), start=1):
        raw = raw.strip()
        if not raw:
            continue
        try:
            entry = CostEntry.model_validate_json(raw)
            datetime.fromisoformat(entry.timestamp)
        except ValueError:
            _warn_unreadable(path, number, raw)
            continue
        entries.append(entry)
    return entries


def summarize_costs(
    cache_dir: Path,
    *,
    target: str | None = None,
    in_flight_usd: float = 0.0,
    now: datetime | None = None,
) -> CostSummary:
    """Compute today (UTC), rolling 7-day, and current UTC calendar month spend."""
    ref = now.astimezone(UTC) if now is not None else datetime.now(UTC)
    day_start = ref.replace(hour=0, minute=0, second=0, microsecond=0)
    week_start = ref - timedelta(days=7)
    month_start = ref.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

    day_total = 0.0
    week_total = 0.0
    month_total = 0.0

    for entry in read_cost_entries(cache_dir):
        if target is not None and entry.target != target:
            continue
        ts = datetime.fromisoformat(entry.timestamp).astimezone(UTC)
        if ts >= day_start:
            day_total += entry.cost_usd
        if ts >= week_start:
            week_total += entry.cost_usd
        if ts >= month_start:
            month_total += entry.cost_usd

    return CostSummary(
        day_usd=round(day_total, 6),
        week_usd=round(week_total, 6),
        month_usd=round(month_total, 6),
        in_flight_usd=round(in_flight_usd, 6),
    )


def check_cost_brake(
    limits: CostLimits,
    summary: CostSummary,
    estimate_usd: float,
) -> str | None:
    """Return a human-readable block reason if running would exceed day, week, or month limits."""
    if limits.day_usd <= 0.0:
        return "day limit is $0.00 (remote disabled)"
    if limits.week_usd <= 0.0:
        return "week limit is $0.00 (remote disabled)"
    if limits.month_usd <= 0.0:
        return "month limit is $0.00 (remote disabled)"

    plus = f" + ${summary.in_flight_usd:.2f} in flight" if summary.in_flight_usd > 0 else ""
    run_txt = f"est. ~${estimate_usd:.4f}"

    if summary.day_usd + summary.in_flight_usd + estimate_usd > limits.day_usd:
        return (
            f"day limit reached: ${summary.day_usd:.2f}{plus}, {run_txt} "
            f"> ${limits.day_usd:.2f}/day"
        )
    if summary.week_usd + summary.in_flight_usd + estimate_usd > limits.week_usd:
        return (
            f"week limit reached: ${summary.week_usd:.2f}{plus}, {run_txt} "
            f"> ${limits.week_usd:.2f}/week"
        )
    if summary.month_usd + summary.in_flight_usd + estimate_usd > limits.month_usd:
        return (
            f"month limit reached: ${summary.month_usd:.2f}{plus}, {run_txt} "
            f"> ${limits.month_usd:.2f}/month"
        )
    return None


def write_exec_meta(
    *,
    cost_usd: float,
    backend: str,
    target: str,
    run_id: str,
    duration_seconds: float,
    env: dict[str, str] | None = None,
) -> None:
    """Write or accumulate exec cost metadata in `DOP_EXEC_META_FILE` for `dop flow` nodes."""
    e = env if env is not None else dict(os.environ)
    meta_path = e.get(EXEC_META_FILE_ENV)
    if not meta_path:
        return
    path = Path(meta_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    prev_cost = 0.0
    prev_duration_ms = 0
    existing: dict[str, Any] = {}
    if path.is_file():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded
                if isinstance(loaded.get("cost_usd"), int | float):
                    prev_cost = float(loaded["cost_usd"])
                if isinstance(loaded.get("duration_ms"), int | float):
                    prev_duration_ms = int(round(float(loaded["duration_ms"])))
        except Exception:
            existing = {}
    payload: dict[str, Any] = {
        **existing,
        "cost_usd": round(prev_cost + cost_usd, 6),
        "backend": backend,
        "target": target,
        "run_id": run_id,
        "duration_ms": prev_duration_ms + int(round(duration_seconds * 1000)),
    }
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
