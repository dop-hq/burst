"""GcpSpotBurstBackend: Cloud Batch jobs on Spot VMs, fed by the Cloud Run runner image."""

from __future__ import annotations

import re
import time
from collections.abc import Mapping, Sequence
from typing import Any

from dop_burst.plugin import (
    RUN_RESERVE_SECONDS,
    SETUP_RESERVE_SECONDS,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskOutcome,
    TaskSpec,
)
from dop_burst_gcp.auth import TokenProvider
from dop_burst_gcp.backend import GcpBurstBackend, _extract_opts
from dop_burst_gcp.batch import PREEMPTED_EXIT, BatchClient
from dop_burst_gcp.gcs import GcsClient
from dop_burst_gcp.image import image_uri_for
from dop_burst_gcp.setup import runner_service_account_email

# Conservative Spot list prices for c3d in europe-west3; `options` override them
USD_PER_VCPU_SECOND = 0.0000075
USD_PER_GIB_SECOND = 0.000001
# A VM is billed while it boots and pulls the image, which the run duration leaves out
BOOT_SECONDS = 90.0
# A job that finds no Spot capacity would wait forever
START_TIMEOUT_MINUTES = 10.0
_NOT_STARTED = frozenset({"QUEUED", "SCHEDULED"})
MAX_CPUS = 60
_ENTRY = (
    'CLOUD_RUN_TASK_INDEX="$BATCH_TASK_INDEX" exec python3 /opt/dop-burst/container_entry.py'
)


class GcpSpotBurstBackend(GcpBurstBackend):
    """BurstBackend executing each task on a Spot VM of its own."""

    name = "gcp-spot"
    max_cpus = MAX_CPUS
    compute = "A Spot VM"

    def __init__(
        self,
        *,
        token_provider: TokenProvider | None = None,
        gcs: GcsClient | None = None,
        batch: BatchClient | None = None,
    ) -> None:
        super().__init__(token_provider=token_provider, gcs=gcs)
        self._run = batch or BatchClient(self._tokens)

    def _platform_reasons(self, execution: Mapping[str, Any]) -> list[str]:
        return []  # a Batch job carries no execution conditions

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        polled = super().poll(handle, cursor, target_config)
        minutes = float(target_config.get("start_timeout_minutes", START_TIMEOUT_MINUTES))
        if polled.done or time.time() - handle.started_at < minutes * 60:
            return polled
        if self._run.get_execution(handle.execution_id).get("state") not in _NOT_STARTED:
            return polled
        self.cancel(handle, target_config)
        reason = f"no Spot VM started within {minutes:g} minutes"
        return BurstPoll(
            done=True,
            failed_infrastructure=True,
            infra_error=reason,
            tasks={key: TaskOutcome(key=key, done=True, error=reason) for key in polled.tasks},
            cursor=polled.cursor,
            measured_cost_usd=0.0,
        )

    def _task_cost(
        self, cpus: int, memory_gib: int, seconds: float, target_config: Mapping[str, Any]
    ) -> float:
        per_cpu = float(target_config.get("usd_per_vcpu_second", USD_PER_VCPU_SECOND))
        per_gib = float(target_config.get("usd_per_gib_second", USD_PER_GIB_SECOND))
        billed = max(60.0, seconds + BOOT_SECONDS)
        return round(billed * (cpus * per_cpu + memory_gib * per_gib), 6)

    def _launch(
        self, req: BurstJobRequest, cpus: int, memory_gib: int, timeout_seconds: int
    ) -> tuple[str, str | None, dict[str, Any]]:
        project, region, bucket, repo, tag = _extract_opts(req.target_config)
        options = req.target_config
        image = req.image or str(
            options.get("image") or image_uri_for(project, region, repo, tag)
        )
        account = str(options.get("service_account") or runner_service_account_email(project))
        machine = str(options.get("machine_type") or f"c3d-highcpu-{cpus}")
        retries = int(options.get("preempt_retries", 1))
        task_spec: dict[str, Any] = {
            "runnables": [
                {
                    "container": {
                        "imageUri": image,
                        "entrypoint": "/bin/sh",
                        "commands": ["-c", _ENTRY],
                    }
                }
            ],
            "computeResource": {"cpuMilli": cpus * 1000, "memoryMib": memory_gib * 1024},
            "environment": {
                "variables": {"DOP_BURST_BUCKET": bucket, "DOP_BURST_RUN_ID": req.run_id}
            },
            "maxRunDuration": f"{timeout_seconds + SETUP_RESERVE_SECONDS}s",
        }
        if retries > 0:
            task_spec["maxRetryCount"] = retries
            task_spec["lifecyclePolicies"] = [
                {"action": "RETRY_TASK", "actionCondition": {"exitCodes": [PREEMPTED_EXIT]}}
            ]
        job = {
            "taskGroups": [
                {
                    "taskSpec": task_spec,
                    "taskCount": str(len(req.tasks)),
                    "parallelism": str(len(req.tasks)),
                    "taskCountPerNode": "1",
                }
            ],
            "allocationPolicy": {
                "instances": [{"policy": {"machineType": machine, "provisioningModel": "SPOT"}}],
                "serviceAccount": {"email": account},
            },
            "logsPolicy": {"destination": "CLOUD_LOGGING"},
        }
        safe = re.sub(r"[^a-z0-9-]", "-", req.run_id.lower())
        job_id = f"dop-{safe}-{int(time.time()) % 100000}"[:63].rstrip("-")
        name, url = self._run.create_job(project=project, region=region, job_id=job_id, job=job)
        # The core's deadline must leave room for the wait for a VM and for every retry.
        start_minutes = float(options.get("start_timeout_minutes", START_TIMEOUT_MINUTES))
        reserve = (
            RUN_RESERVE_SECONDS
            + max(0, retries) * (timeout_seconds + SETUP_RESERVE_SECONDS)
            + start_minutes * 60
        )
        meta = {"job_id": job_id, "machine_type": machine, "reserve_seconds": reserve}
        return name, url, meta

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        # Every task runs on a VM of the widest task's size
        cpus = max(t.cpus for t in tasks)
        memory = max(t.memory_gib for t in tasks)
        each = self._task_cost(cpus, memory, expected_seconds, target_config)
        return round(each * len(tasks), 6)


__all__ = ["GcpSpotBurstBackend"]
