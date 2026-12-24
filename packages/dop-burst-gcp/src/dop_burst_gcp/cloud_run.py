"""Minimal HTTPS client for Google Cloud Run Admin v2 API (Jobs & Executions)."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from collections.abc import Mapping
from typing import Any

from dop_burst_gcp.auth import TokenProvider

RUN_API_BASE = "https://run.googleapis.com/v2"
LOG_ENTRIES_URL = "https://logging.googleapis.com/v2/entries:list"
# Cloud Logging may answer with an empty page and a token to search on
_LOG_PAGES = 3


class CloudRunError(RuntimeError):
    """A request the API refused, with its HTTP status."""

    def __init__(self, message: str, status: int) -> None:
        super().__init__(message)
        self.status = status


class CloudRunClient:
    """Direct Cloud Run Admin v2 client for managing jobs and executions."""

    def __init__(self, token_provider: TokenProvider, *, timeout_seconds: float = 60.0) -> None:
        self._tokens = token_provider
        self._timeout = timeout_seconds

    def _request_json(
        self,
        method: str,
        url: str,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        for attempt in range(2):
            headers = {
                "Authorization": f"Bearer {self._tokens.get_token()}",
                "Accept": "application/json",
            }
            if body is not None:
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
                raise CloudRunError(
                    f"Cloud Run {method} {url} failed ({exc.code}): {detail}", exc.code
                ) from exc
        raise AssertionError("unreachable")

    def _wait_operation(
        self, op: dict[str, Any], *, max_wait_seconds: float = 120.0
    ) -> dict[str, Any]:
        if op.get("done"):
            if op.get("error"):
                raise RuntimeError(f"Cloud Run operation failed: {op['error']}")
            return op
        name = op.get("name")
        if not isinstance(name, str):
            return op
        deadline = time.monotonic() + max_wait_seconds
        while time.monotonic() < deadline:
            time.sleep(1.5)
            current = self._request_json("GET", f"{RUN_API_BASE}/{name}")
            if current.get("done"):
                if current.get("error"):
                    raise RuntimeError(f"Cloud Run operation failed: {current['error']}")
                return current
        raise RuntimeError(f"Cloud Run operation timed out: {name}")

    def get_job(self, project: str, region: str, job_id: str) -> dict[str, Any] | None:
        url = f"{RUN_API_BASE}/projects/{project}/locations/{region}/jobs/{job_id}"
        for attempt in range(2):
            headers = {
                "Authorization": f"Bearer {self._tokens.get_token()}",
                "Accept": "application/json",
            }
            req = urllib.request.Request(url, headers=headers, method="GET")
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as resp:
                    return dict(json.loads(resp.read().decode("utf-8")))
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    return None
                if exc.code == 401 and attempt == 0:
                    exc.read()
                    self._tokens.invalidate()
                    continue
                detail = exc.read().decode("utf-8", errors="replace")
                raise RuntimeError(f"Cloud Run get_job failed ({exc.code}): {detail}") from exc
        raise AssertionError("unreachable")

    def ensure_job(
        self,
        *,
        project: str,
        region: str,
        job_id: str,
        image: str,
        cpus: int,
        memory_gib: int,
        service_account: str,
        default_timeout_seconds: int = 1800,
    ) -> dict[str, Any]:
        """Create or update the Cloud Run Job template for `(cpus, memory_gib, image)`."""
        desired_spec: dict[str, Any] = {
            "template": {
                "taskCount": 1,
                "template": {
                    "maxRetries": 0,
                    "timeout": f"{default_timeout_seconds}s",
                    "serviceAccount": service_account,
                    "executionEnvironment": "EXECUTION_ENVIRONMENT_GEN2",
                    "containers": [
                        {
                            "image": image,
                            "resources": {
                                "limits": {
                                    "cpu": str(cpus),
                                    "memory": f"{memory_gib}Gi",
                                }
                            },
                        }
                    ],
                },
            }
        }
        existing = self.get_job(project, region, job_id)
        if existing is None:
            url = f"{RUN_API_BASE}/projects/{project}/locations/{region}/jobs?jobId={job_id}"
            try:
                return self._create_job(url, desired_spec)
            except CloudRunError as exc:
                if exc.status != 409:
                    raise
                # another run created it since the look above
                existing = self.get_job(project, region, job_id)
                if existing is None:
                    raise

        # a job another run is still creating or updating cannot be executed yet
        deadline = time.monotonic() + 120.0
        while existing.get("reconciling") and time.monotonic() < deadline:
            time.sleep(1.5)
            existing = self.get_job(project, region, job_id) or existing
        tpl = existing.get("template", {}).get("template", {})
        containers = tpl.get("containers", [{}])
        c0 = containers[0] if containers else {}
        limits = c0.get("resources", {}).get("limits", {})
        if (
            c0.get("image") == image
            and str(limits.get("cpu")) == str(cpus)
            and str(limits.get("memory")) == f"{memory_gib}Gi"
            and tpl.get("serviceAccount") == service_account
        ):
            return existing
        url = f"{RUN_API_BASE}/projects/{project}/locations/{region}/jobs/{job_id}"
        op = self._request_json("PATCH", url, desired_spec)
        self._wait_operation(op)
        return existing

    def _create_job(self, url: str, spec: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(3):
            try:
                op = self._request_json("POST", url, spec)
                return self._wait_operation(op)
            except RuntimeError as exc:
                # a service account just created takes a moment to be known
                if attempt < 2 and "service account" in str(exc).lower():
                    time.sleep(5.0)
                    continue
                raise
        raise AssertionError("unreachable")

    def run_job(
        self,
        *,
        project: str,
        region: str,
        job_id: str,
        task_count: int,
        timeout_seconds: int,
        env_vars: dict[str, str],
    ) -> tuple[str, str | None]:
        """Trigger a Cloud Run Job execution and return `(execution_name, console_url)`."""
        url = f"{RUN_API_BASE}/projects/{project}/locations/{region}/jobs/{job_id}:run"
        payload: dict[str, Any] = {
            "overrides": {
                "taskCount": task_count,
                "timeout": f"{timeout_seconds}s",
                "containerOverrides": [
                    {
                        "env": [{"name": k, "value": v} for k, v in sorted(env_vars.items())],
                    }
                ],
            }
        }
        op = self._request_json("POST", url, payload)
        raw_meta = op.get("metadata")
        raw_resp = op.get("response")
        meta: dict[str, Any] = raw_meta if isinstance(raw_meta, dict) else {}
        resp: dict[str, Any] = raw_resp if isinstance(raw_resp, dict) else {}
        exec_name = str(meta.get("name") or resp.get("name") or op.get("name") or "")
        if not exec_name:
            raise RuntimeError(f"Cloud Run :run returned no execution name: {op}")
        short_exec = exec_name.rsplit("/", 1)[-1]
        log_uri = meta.get("logUri") or resp.get("logUri")
        if not log_uri:
            try:
                log_uri = self.get_execution(exec_name).get("logUri")
            except (RuntimeError, OSError):
                log_uri = None  # the execution runs; only its link falls back
        console_url = str(log_uri) if log_uri else (
            f"https://console.cloud.google.com/run/jobs/executions/details/"
            f"{region}/{short_exec}/tasks?project={project}"
        )
        return exec_name, console_url

    def get_execution(self, execution_name: str) -> dict[str, Any]:
        return self._request_json("GET", f"{RUN_API_BASE}/{execution_name}")

    def final_system_log(self, execution: Mapping[str, Any]) -> str | None:
        """The newest platform line Cloud Logging holds for `execution`, if readable."""
        parts = str(execution.get("name", "")).split("/")
        if len(parts) != 8:
            return None
        _, project, _, region, _, job_id, _, short_name = parts
        query = [
            'resource.type="cloud_run_job"',
            f'resource.labels.location="{region}"',
            f'resource.labels.job_name="{job_id}"',
            f'labels."run.googleapis.com/execution_name"="{short_name}"',
            f'logName="projects/{project}/logs/run.googleapis.com%2Fvarlog%2Fsystem"',
        ]
        if execution.get("createTime"):
            query.append(f'timestamp>="{execution["createTime"]}"')
        body: dict[str, Any] = {
            "resourceNames": [f"projects/{project}"],
            "filter": " AND ".join(query),
            "orderBy": "timestamp desc",
            "pageSize": 1,
        }
        try:
            for _page in range(_LOG_PAGES):
                found = self._request_json("POST", LOG_ENTRIES_URL, body)
                for entry in found.get("entries") or []:
                    payload = entry.get("jsonPayload") or {}
                    line = entry.get("textPayload") or payload.get("message")
                    return str(line) if line else None
                if not found.get("nextPageToken"):
                    break
                body = {**body, "pageToken": found["nextPageToken"]}
        except (RuntimeError, OSError, ValueError):
            return None  # the line only explains a failure the poll reports anyway
        return None

    def cancel_execution(self, execution_name: str) -> dict[str, Any]:
        return self._request_json("POST", f"{RUN_API_BASE}/{execution_name}:cancel", {})
