"""Minimal HTTPS client for Google Cloud Batch v1 jobs on Spot VMs."""

from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.request
from typing import Any

from dop_burst_gcp.auth import TokenProvider

BATCH_API_BASE = "https://batch.googleapis.com/v1"
# Batch ends a task with this code when Compute Engine takes the Spot VM back
PREEMPTED_EXIT = 50001
_FINAL_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED", "DELETION_IN_PROGRESS"})
_EXIT_CODE = re.compile(r"exit code (\d+)")


class BatchClient:
    """Creates, reads and cancels Batch jobs."""

    def __init__(self, token_provider: TokenProvider, *, timeout_seconds: float = 60.0) -> None:
        self._tokens = token_provider
        self._timeout = timeout_seconds

    def _request_json(
        self, method: str, url: str, body: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        data = None if body is None else json.dumps(body).encode("utf-8")
        for attempt in range(2):
            headers = {
                "Authorization": f"Bearer {self._tokens.get_token()}",
                "Accept": "application/json",
            }
            if data is not None:
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as resp:
                    raw = resp.read().decode("utf-8")
                    return dict(json.loads(raw)) if raw.strip() else {}
            except urllib.error.HTTPError as exc:
                if exc.code == 401 and attempt == 0:
                    exc.read()
                    self._tokens.invalidate()
                    continue
                detail = exc.read().decode("utf-8", errors="replace")
                raise RuntimeError(f"Batch {method} {url} failed ({exc.code}): {detail}") from exc
        raise AssertionError("unreachable")

    def create_job(
        self, *, project: str, region: str, job_id: str, job: dict[str, Any]
    ) -> tuple[str, str]:
        """Submit `job`; return its resource name and console URL."""
        url = f"{BATCH_API_BASE}/projects/{project}/locations/{region}/jobs?job_id={job_id}"
        created = self._request_json("POST", url, job)
        name = str(created.get("name") or f"projects/{project}/locations/{region}/jobs/{job_id}")
        console = (
            f"https://console.cloud.google.com/batch/jobsDetail/regions/{region}"
            f"/jobs/{job_id}?project={project}"
        )
        return name, console

    def get_execution(self, name: str) -> dict[str, Any]:
        """The job in the shape the backend's poll reads."""
        return execution_from_job(self._request_json("GET", f"{BATCH_API_BASE}/{name}"))

    def cancel_execution(self, name: str) -> dict[str, Any]:
        return self._request_json("POST", f"{BATCH_API_BASE}/{name}:cancel", {})


def execution_from_job(job: dict[str, Any], *, now: float | None = None) -> dict[str, Any]:
    """Map a Batch job to `billedSeconds`, `completionTime` and `failureReason`."""
    status = job.get("status") or {}
    state = str(status.get("state", ""))
    execution: dict[str, Any] = {"name": job.get("name")}
    if state not in _FINAL_STATES:
        return execution
    execution["completionTime"] = now if now is not None else job.get("updateTime") or time.time()
    raw_duration = str(status.get("runDuration", "")).removesuffix("s")
    if raw_duration:
        execution["billedSeconds"] = float(raw_duration)
    codes = [
        int(match.group(1))
        for event in status.get("statusEvents") or []
        for match in _EXIT_CODE.finditer(str(event.get("description", "")))
    ]
    if state == "FAILED" and codes and codes[-1] == PREEMPTED_EXIT:
        execution["failureReason"] = "the Spot VM was preempted"
    return execution
