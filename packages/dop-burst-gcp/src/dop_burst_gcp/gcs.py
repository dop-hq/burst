"""Minimal HTTPS client for Google Cloud Storage JSON API (Python stdlib only)."""

from __future__ import annotations

import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from dop_burst_gcp.auth import TokenProvider

STORAGE_BASE = "https://storage.googleapis.com"


class GcsClient:
    """Direct GCS JSON API client supporting object checks, uploads, downloads, and range reads."""

    def __init__(self, token_provider: TokenProvider, *, timeout_seconds: float = 60.0) -> None:
        self._tokens = token_provider
        self._timeout = timeout_seconds

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = {"Authorization": f"Bearer {self._tokens.get_token()}"}
        if extra:
            headers.update(extra)
        return headers

    def _open_with_auth_retry(
        self,
        url: str,
        *,
        data: bytes | None = None,
        method: str = "GET",
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[int, bytes]:
        for attempt in range(2):
            req = urllib.request.Request(
                url,
                data=data,
                headers=self._headers(extra_headers),
                method=method,
            )
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as resp:
                    return int(resp.status), bytes(resp.read())
            except urllib.error.HTTPError as exc:
                if exc.code == 401 and attempt == 0:
                    exc.read()
                    self._tokens.invalidate()
                    continue
                raise
        raise AssertionError("unreachable")

    def object_exists(self, bucket: str, key: str) -> bool:
        encoded = urllib.parse.quote(key, safe="")
        url = f"{STORAGE_BASE}/storage/v1/b/{bucket}/o/{encoded}"
        try:
            status, _ = self._open_with_auth_retry(url, method="GET")
            return status == 200
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return False
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(
                f"GCS object_exists({bucket}/{key}) failed ({exc.code}): {detail}"
            ) from exc

    def upload_bytes(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> None:
        encoded = urllib.parse.quote(key, safe="")
        url = f"{STORAGE_BASE}/upload/storage/v1/b/{bucket}/o?uploadType=media&name={encoded}"
        try:
            self._open_with_auth_retry(
                url,
                data=data,
                method="POST",
                extra_headers={"Content-Type": content_type},
            )
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(f"GCS upload({bucket}/{key}) failed ({exc.code}): {detail}") from exc

    def upload_file(
        self,
        bucket: str,
        key: str,
        path: Path,
        *,
        content_type: str = "application/octet-stream",
    ) -> None:
        self.upload_bytes(bucket, key, path.read_bytes(), content_type=content_type)

    def download_bytes(self, bucket: str, key: str) -> bytes | None:
        encoded = urllib.parse.quote(key, safe="")
        url = f"{STORAGE_BASE}/storage/v1/b/{bucket}/o/{encoded}?alt=media"
        try:
            _, body = self._open_with_auth_retry(url, method="GET")
            return body
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(
                f"GCS download({bucket}/{key}) failed ({exc.code}): {detail}"
            ) from exc

    def download_range(self, bucket: str, key: str, offset: int) -> bytes:
        """Download bytes from `offset` to EOF; returns b'' if object is missing or unchanged."""
        encoded = urllib.parse.quote(key, safe="")
        url = f"{STORAGE_BASE}/storage/v1/b/{bucket}/o/{encoded}?alt=media"
        try:
            _, body = self._open_with_auth_retry(
                url,
                method="GET",
                extra_headers={"Range": f"bytes={offset}-"},
            )
            return body
        except urllib.error.HTTPError as exc:
            if exc.code in (404, 416):
                return b""
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(
                f"GCS download_range({bucket}/{key}@{offset}) failed ({exc.code}): {detail}"
            ) from exc
