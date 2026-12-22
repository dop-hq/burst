"""OAuth2 access token provider backed by `gcloud auth print-access-token`."""

from __future__ import annotations

import subprocess
import time
from typing import Protocol


class TokenProvider(Protocol):
    def get_token(self) -> str: ...
    def invalidate(self) -> None: ...


class GcloudTokenProvider:
    """Fetches and caches an OAuth2 access token from the local gcloud CLI."""

    def __init__(self, *, ttl_seconds: float = 2700.0) -> None:
        self._ttl_seconds = ttl_seconds
        self._token: str | None = None
        self._expires_at: float = 0.0

    def invalidate(self) -> None:
        """Drop the cached token so the next `get_token()` fetches a fresh one."""
        self._token = None
        self._expires_at = 0.0

    def get_token(self) -> str:
        now = time.monotonic()
        if self._token is not None and now < self._expires_at:
            return self._token
        proc = subprocess.run(
            ["gcloud", "auth", "print-access-token", "--quiet"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            err = proc.stderr.strip() or "no token returned"
            raise RuntimeError(f"gcloud auth print-access-token failed: {err}")
        self._token = proc.stdout.strip()
        self._expires_at = now + self._ttl_seconds
        return self._token
