"""RWX CLI JSON output, prefixed log-stream parsing, and task completion checks."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any

from dop_burst.plugin import parse_exit_line

_LOG_LINE_RE = re.compile(r"^(\S+)\t(stdout|stderr|exec|rwx)\t(.*)$")


def parse_rwx_json(text: str) -> dict[str, Any] | None:
    """Parse JSON printed by `rwx ... --json`, tolerating warning lines before the first `{`."""
    idx = text.find("{")
    if idx < 0:
        return None
    try:
        parsed = json.loads(text[idx:])
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def extract_body_lines(raw: str) -> list[str]:
    """Return task stdout/stderr lines with RWX's `<ts>\\t<source>\\t` prefix stripped."""
    lines: list[str] = []
    for line in raw.splitlines():
        m = _LOG_LINE_RE.match(line)
        if m and m.group(2) in ("stdout", "stderr"):
            lines.append(m.group(3))
    return lines


def find_stamped_exit_line(raw: str, run_id: str) -> tuple[int, float | None] | None:
    """Find the last exit line of `run_id` in an RWX log and its server timestamp (epoch s)."""
    found: tuple[int, float | None] | None = None
    for line in raw.splitlines():
        m = _LOG_LINE_RE.match(line)
        if not m or m.group(2) not in ("stdout", "stderr"):
            continue
        code = parse_exit_line(m.group(3), run_id)
        if code is None:
            continue
        ts: float | None = None
        try:
            ts = datetime.fromisoformat(m.group(1).replace("Z", "+00:00")).timestamp()
        except ValueError:
            ts = None
        found = (code, ts)
    return found


def still_open(result: dict[str, Any] | None) -> bool | None:
    """Whether a task-scoped `rwx results --json` response indicates the task is still running."""
    if not isinstance(result, dict):
        return None
    if result.get("CompletedAt"):
        return False
    status = result.get("Status")
    if isinstance(status, dict):
        execution = status.get("Execution")
        if isinstance(execution, str):
            return execution not in ("finished", "aborted")
    return True
