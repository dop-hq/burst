"""The repo's tracked files, the only files of the checkout a doc or repo test reads."""

from __future__ import annotations

import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def tracked(*patterns: str, repo: Path = REPO) -> list[Path]:
    """Return tracked files matching git pathspecs `patterns`, sorted as existing absolute paths."""
    out = subprocess.run(
        ["git", "ls-files", "--cached", "-z", "--", *patterns],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return sorted(p for p in (repo / name for name in out.split("\0") if name) if p.is_file())
