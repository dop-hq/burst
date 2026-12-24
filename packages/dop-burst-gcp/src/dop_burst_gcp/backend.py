"""GcpBurstBackend: Cloud Run Jobs BurstBackend plugin for dop-burst."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import tarfile
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from dop_burst.plugin import (
    CONTRACT_VERSION,
    SETUP_RESERVE_SECONDS,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskOutcome,
    TaskSpec,
)
from dop_burst_gcp.auth import GcloudTokenProvider, TokenProvider
from dop_burst_gcp.cloud_run import CloudRunClient
from dop_burst_gcp.gcs import GcsClient
from dop_burst_gcp.image import build_and_push_image, image_uri_for
from dop_burst_gcp.pricing import cost_for
from dop_burst_gcp.setup import runner_service_account_email, setup_gcp


def _extract_opts(target_config: Mapping[str, Any]) -> tuple[str, str, str, str, str]:
    raw_project = str(target_config.get("project", "")).strip()
    if not raw_project:
        raise ValueError(
            "GCP target is missing required option 'project'. "
            "Configure it in ~/.config/dop/policy.yaml under burst.targets.<name>.options.project."
        )
    project = raw_project
    region = str(target_config.get("region", "europe-west3"))
    bucket = str(target_config.get("bucket", f"{project}-dop-burst"))
    repo = str(target_config.get("repo", "dop-burst"))
    image_tag = str(target_config.get("image_tag", "base"))
    return project, region, bucket, repo, image_tag


# Cloud Run rejects a container with more vCPUs with HTTP 400
MAX_CPUS = 8


def _billed_seconds(execution: Mapping[str, Any], started_at: float) -> float:
    """Container lifetime of a completed execution, from the API's own timestamps when present."""
    try:
        start = datetime.fromisoformat(str(execution["startTime"]))
        end = datetime.fromisoformat(str(execution["completionTime"]))
        return max(0.0, (end - start).total_seconds())
    except (KeyError, ValueError, TypeError):
        return max(0.0, time.time() - started_at)


def _job_id_for(
    cpus: int, memory_gib: int, tag: str, *, image: str, repo: str, service_account: str
) -> str:
    """Name the job after all it holds, so runs that differ there never share one."""
    safe_tag = (
        "".join(c if c.isalnum() or c == "-" else "-" for c in tag.lower())[:20].strip("-")
        or "base"
    )
    holds = json.dumps([image, repo, service_account])
    digest = hashlib.sha256(holds.encode("utf-8")).hexdigest()[:8]
    return f"dop-burst-{safe_tag}-{cpus}c-{memory_gib}g-{digest}"


def _missing_results(task_keys: Sequence[str]) -> str:
    names = ", ".join(f"result-{key}.json" for key in task_keys)
    return f"missing {names} after execution completed"


def _condition_messages(execution: Mapping[str, Any]) -> list[str]:
    """What the failed conditions say, or the `Completed` one when none failed."""
    conditions = execution.get("conditions") or []
    told = [c for c in conditions if c.get("state") == "CONDITION_FAILED"] or [
        c for c in conditions if c.get("type") == "Completed"
    ]
    messages = (
        " ".join(
            str(c.get("message") or c.get("executionReason") or c.get("reason") or "").split()
        )
        for c in told
    )
    return list(dict.fromkeys(m for m in messages if m))


class GcpBurstBackend:
    """BurstBackend executing tasks on Google Cloud Run Jobs (Gen2 MicroVMs)."""

    name = "gcp"
    contract_version = CONTRACT_VERSION
    max_cpus = MAX_CPUS
    compute = "Cloud Run"

    def __init__(
        self,
        *,
        token_provider: TokenProvider | None = None,
        gcs: GcsClient | None = None,
        cloud_run: CloudRunClient | None = None,
    ) -> None:
        self._tokens: TokenProvider = token_provider or GcloudTokenProvider()
        self._gcs = gcs or GcsClient(self._tokens)
        self._run: Any = cloud_run or CloudRunClient(self._tokens)

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        # `start` gives every task the size of the widest one.
        cpus = max(t.cpus for t in tasks)
        memory = max(t.memory_gib for t in tasks)
        each = self._task_cost(cpus, memory, expected_seconds, target_config)
        return round(each * len(tasks), 6)

    def setup(self, target_config: Mapping[str, Any]) -> dict[str, str]:
        project, region, bucket, repo, _ = _extract_opts(target_config)
        return setup_gcp(project=project, region=region, bucket=bucket, repo=repo)

    def sync_image(
        self,
        target_config: Mapping[str, Any],
        *,
        dockerfile: Path | None = None,
        context_dir: Path | None = None,
    ) -> str:
        project, region, _, repo, tag = _extract_opts(target_config)
        raw_includes = target_config.get("image_includes")
        includes = (
            [str(item) for item in raw_includes] if isinstance(raw_includes, list) else None
        )
        uri = build_and_push_image(
            project=project,
            region=region,
            repo=repo,
            tag=tag,
            dockerfile=dockerfile,
            context_dir=context_dir,
            image_includes=includes,
        )
        sys.stderr.write(f"sync-image: pushed {uri}\n")
        return uri

    def start(self, req: BurstJobRequest) -> BurstHandle:
        project, region, bucket, repo, tag = _extract_opts(req.target_config)
        max_cpus = max(t.cpus for t in req.tasks)
        if max_cpus > self.max_cpus:
            raise ValueError(
                f"{self.compute} allows at most {self.max_cpus} vCPUs per task, got {max_cpus}"
            )

        base_object: str | None = None
        if req.bundle.base_sha is not None:
            candidate = f"cache/trees/{req.bundle.repo_id}/{req.bundle.base_sha}.tar.gz"
            if self._gcs.object_exists(bucket, candidate):
                base_object = candidate
            elif (
                req.bundle.base_archive_path is not None and req.bundle.base_archive_path.is_file()
            ):
                self._gcs.upload_file(
                    bucket, candidate, req.bundle.base_archive_path, content_type="application/gzip"
                )
                base_object = candidate

        overlay_object = f"runs/{req.run_id}/input/overlay.tar.gz"
        self._gcs.upload_file(
            bucket, overlay_object, req.bundle.overlay_archive_path, content_type="application/gzip"
        )

        prepare_cmd = req.prepare_cmd or req.target_config.get("prepare_cmd")
        job_manifest: dict[str, Any] = {
            "run_id": req.run_id,
            "repo_id": req.bundle.repo_id,
            "base_object": base_object,
            "overlay_object": overlay_object,
            "deleted_paths": req.bundle.deleted_paths,
            "expected_tree": req.bundle.expected_tree,
            "tasks": [t.model_dump() for t in req.tasks],
        }
        if isinstance(prepare_cmd, list) and prepare_cmd:
            job_manifest["prepare_cmd"] = [str(part) for part in prepare_cmd]
        self._gcs.upload_bytes(
            bucket,
            f"runs/{req.run_id}/input/job.json",
            (json.dumps(job_manifest, indent=2) + "\n").encode("utf-8"),
            content_type="application/json",
        )

        max_mem = max(t.memory_gib for t in req.tasks)
        max_timeout = max(t.timeout_seconds for t in req.tasks)
        execution_id, console_url, meta = self._launch(req, max_cpus, max_mem, max_timeout)

        return BurstHandle(
            run_id=req.run_id,
            backend=self.name,
            target=str(req.target_config.get("target_name", "gcp")),
            execution_id=execution_id,
            url=console_url,
            started_at=time.time(),
            estimated_cost_usd=self.estimate_cost_usd(req.tasks, 60.0, req.target_config),
            meta={
                "bucket": bucket,
                **meta,
                "task_keys": [t.key for t in req.tasks],
                "cpus": max_cpus,
                "memory_gib": max_mem,
            },
        )

    def _launch(
        self, req: BurstJobRequest, cpus: int, memory_gib: int, timeout_seconds: int
    ) -> tuple[str, str | None, dict[str, Any]]:
        """Start the uploaded run; return its execution id, console URL and handle meta."""
        project, region, bucket, repo, tag = _extract_opts(req.target_config)
        image_uri = req.image or str(
            req.target_config.get("image") or image_uri_for(project, region, repo, tag)
        )
        sa_email = str(
            req.target_config.get("service_account") or runner_service_account_email(project)
        )
        job_id = _job_id_for(
            cpus, memory_gib, tag, image=image_uri, repo=repo, service_account=sa_email
        )
        # The platform counts from before the download, the runner from the command's start.
        platform_timeout = timeout_seconds + SETUP_RESERVE_SECONDS
        self._run.ensure_job(
            project=project,
            region=region,
            job_id=job_id,
            image=image_uri,
            cpus=cpus,
            memory_gib=memory_gib,
            service_account=sa_email,
            default_timeout_seconds=platform_timeout,
        )
        execution_id, console_url = self._run.run_job(
            project=project,
            region=region,
            job_id=job_id,
            task_count=len(req.tasks),
            timeout_seconds=platform_timeout,
            env_vars={"DOP_BURST_BUCKET": bucket, "DOP_BURST_RUN_ID": req.run_id},
        )
        return execution_id, console_url, {"job_id": job_id}

    def _task_cost(
        self, cpus: int, memory_gib: int, seconds: float, target_config: Mapping[str, Any]
    ) -> float:
        return cost_for(cpus, memory_gib, seconds)

    def _platform_reasons(self, execution: Mapping[str, Any]) -> list[str]:
        """Why the platform ended the execution, as far as it tells."""
        reasons = [f"{self.compute}: {m}" for m in _condition_messages(execution)]
        line = self._run.final_system_log(execution)
        if line:
            reasons.append(f"last system log: {' '.join(line.split())}")
        return reasons

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        _, _, bucket, _, _ = _extract_opts(target_config)
        bucket = str(handle.meta.get("bucket", bucket))
        task_keys = [str(k) for k in handle.meta.get("task_keys", ["run"])]
        cpus = int(handle.meta.get("cpus", 4))
        mem = int(handle.meta.get("memory_gib", 8))

        execution = self._run.get_execution(handle.execution_id)
        completed = bool(execution.get("completionTime"))

        new_cursor = dict(cursor)
        log_chunks: dict[str, str] = {}
        for tkey in task_keys:
            offset = new_cursor.get(tkey, 0)
            chunk_bytes = self._gcs.download_range(
                bucket, f"runs/{handle.run_id}/live/{tkey}.log", offset
            )
            if chunk_bytes:
                log_chunks[tkey] = chunk_bytes.decode("utf-8", errors="replace")
                new_cursor[tkey] = offset + len(chunk_bytes)

        tasks_out: dict[str, TaskOutcome] = {}
        measured_cost: float | None = None
        infra_error: str | None = None
        failed_infra = False

        if completed:
            preempted = execution.get("preemptedTasks") or []
            results: dict[str, bytes] = {}
            lost: list[str] = []
            missing: list[str] = []
            for index, tkey in enumerate(task_keys):
                # a result a preempted runner wrote is no verdict of the command
                if index in preempted:
                    lost.append(tkey)
                    continue
                raw_res = self._gcs.download_bytes(
                    bucket, f"runs/{handle.run_id}/artifacts/result-{tkey}.json"
                )
                if raw_res is None:
                    missing.append(tkey)
                else:
                    results[tkey] = raw_res
            platform = self._platform_reasons(execution) if missing else []
            preemption = ["the Spot VM was preempted"] if lost else []
            for tkey in task_keys:
                if tkey in results:
                    data = json.loads(results[tkey].decode("utf-8"))
                    dur = float(data.get("duration_seconds", 1.0))
                    tasks_out[tkey] = TaskOutcome(
                        key=tkey,
                        done=True,
                        exit_code=int(data["exit_code"])
                        if data.get("exit_code") is not None
                        else None,
                        duration_seconds=dur,
                        error=str(data["error"]) if data.get("error") else None,
                    )
                else:
                    why = preemption if tkey in lost else [_missing_results([tkey]), *platform]
                    tasks_out[tkey] = TaskOutcome(key=tkey, done=True, error="; ".join(why))
            if lost or missing:
                failed_infra = True
                unexplained = [_missing_results(missing), *platform] if missing else []
                infra_error = "; ".join(preemption + unexplained)
            billed = execution.get("billedSeconds")
            seconds = (
                float(billed)
                if billed is not None
                else _billed_seconds(execution, handle.started_at)
            )
            per_task = self._task_cost(cpus, mem, seconds, target_config)
            measured_cost = round(per_task * len(task_keys), 6)
        else:
            for tkey in task_keys:
                tasks_out[tkey] = TaskOutcome(key=tkey, done=False)

        return BurstPoll(
            done=completed,
            failed_infrastructure=failed_infra,
            infra_error=infra_error,
            tasks=tasks_out,
            log_chunks=log_chunks,
            cursor=new_cursor,
            measured_cost_usd=measured_cost,
        )

    def fetch_artifacts(
        self,
        handle: BurstHandle,
        dest_dir: Path,
        target_config: Mapping[str, Any],
    ) -> None:
        _, _, bucket, _, _ = _extract_opts(target_config)
        bucket = str(handle.meta.get("bucket", bucket))
        task_keys = [str(k) for k in handle.meta.get("task_keys", ["run"])]
        dest_dir.mkdir(parents=True, exist_ok=True)

        for idx, tkey in enumerate(task_keys):
            raw = self._gcs.download_bytes(bucket, f"runs/{handle.run_id}/artifacts/{tkey}.tar.gz")
            if raw is None:
                continue
            target = dest_dir if idx == 0 else (dest_dir / f"task-{tkey}")
            target.mkdir(parents=True, exist_ok=True)
            with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tar:
                tar.extractall(path=target, filter="data")

    def cancel(
        self,
        handle: BurstHandle,
        target_config: Mapping[str, Any],
    ) -> None:
        self._run.cancel_execution(handle.execution_id)
