"""Progress lines a command prints so `--status` can show how far it is."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

PROGRESS_PREFIX = "burst: progress="
MAX_PROGRESS_CHARS = 32_000


def parse_progress_line(line: str) -> dict[str, Any] | None:
    """Return the JSON object of a `burst: progress={...}` line, or None for any other line."""
    text = line.strip()
    if not text.startswith(PROGRESS_PREFIX) or len(text) > MAX_PROGRESS_CHARS:
        return None
    try:
        data = json.loads(text[len(PROGRESS_PREFIX) :])
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def _is_oversized(line: str) -> bool:
    text = line.strip()
    return text.startswith(PROGRESS_PREFIX) and len(text) > MAX_PROGRESS_CHARS


def progress_text(data: dict[str, Any] | None) -> str:
    """Return the `text` a command gave its progress, joined over the tasks of a remote run."""
    if not data:
        return ""
    tasks = data.get("tasks")
    parts = list(tasks.values()) if isinstance(tasks, dict) else [data]
    texts = [p.get("text") for p in parts if isinstance(p, dict)]
    return " | ".join(t for t in texts if isinstance(t, str) and t)


class ProgressFilter:
    """Takes progress lines out of a chunked text stream and reports each one.

    A chunk may end inside a line. Only a tail that can still become a progress line is held
    back, so every other partial line passes through at once.
    """

    def __init__(self, on_progress: Callable[[dict[str, Any]], None]) -> None:
        self._on_progress = on_progress
        self._held = ""
        self._mid_line = False

    def feed(self, chunk: str) -> str:
        """Return `chunk` without its progress lines."""
        text = self._held + chunk
        self._held = ""
        kept: list[str] = []
        parts = text.split("\n")
        lines = [part + "\n" for part in parts[:-1]] + ([parts[-1]] if parts[-1] else [])
        for line in lines:
            ended = line.endswith("\n")
            if not self._mid_line:
                if not ended and (
                    line.startswith(PROGRESS_PREFIX) or PROGRESS_PREFIX.startswith(line)
                ):
                    self._held = line
                    continue
                found = parse_progress_line(line) if ended else None
                if found is not None:
                    self._on_progress(found)
                    continue
                if ended and _is_oversized(line):
                    continue
            kept.append(line)
            self._mid_line = not ended
        return "".join(kept)

    def flush(self) -> str:
        """Return the held tail once the stream has ended."""
        held, self._held = self._held, ""
        return held


def strip_progress_lines(log: Path) -> None:
    """Rewrite `log` without its progress lines; a missing log stays missing."""
    if not log.is_file():
        return
    text = log.read_text(encoding="utf-8", errors="replace")
    if PROGRESS_PREFIX not in text:
        return
    kept = [
        ln
        for ln in text.splitlines(keepends=True)
        if parse_progress_line(ln) is None and not _is_oversized(ln)
    ]
    log.write_text("".join(kept), encoding="utf-8")
