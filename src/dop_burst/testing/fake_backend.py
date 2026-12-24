"""In-process fake BurstBackend for core unit tests (no cloud or subprocess required)."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from dop_burst.protocols import (
    CONTRACT_VERSION,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskOutcome,
    TaskSpec,
)
from dop_burst.wrapper import format_exit_line


class FakeBurstBackend:
    """Deterministic fake backend for testing routing, cost brake, watchdog, and resume."""

    name = "fake"
    contract_version = CONTRACT_VERSION

    def __init__(
        self,
        *,
        exit_code: int = 0,
        log_lines: list[str] | None = None,
        cost_per_vcpu_s: float = 0.000024,
        measured_cost_usd: float | None = None,
        hang_after_exit_line: bool = False,
        override_tree: str | None = None,
        infra_error: str | None = None,
    ) -> None:
        self.exit_code = exit_code
        self.log_lines = log_lines if log_lines is not None else ["running fake task\n"]
        self.cost_per_vcpu_s = cost_per_vcpu_s
        self.measured_cost_usd = measured_cost_usd
        self.hang_after_exit_line = hang_after_exit_line
        self.override_tree = override_tree
        self.infra_error = infra_error
        self.started_requests: list[BurstJobRequest] = []
        self.cancelled_handles: list[BurstHandle] = []
        self._polls: dict[str, int] = {}
        self._trees: dict[str, str] = {}

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        total_vcpus = sum(t.cpus for t in tasks)
        return round(total_vcpus * max(1.0, expected_seconds) * self.cost_per_vcpu_s, 6)

    def start(self, req: BurstJobRequest) -> BurstHandle:
        self.started_requests.append(req)
        exec_id = f"fake-exec-{len(self.started_requests)}"
        self._polls[exec_id] = 0
        self._trees[exec_id] = self.override_tree or req.bundle.expected_tree
        return BurstHandle(
            run_id=req.run_id,
            backend=self.name,
            target=str(req.target_config.get("target_name", "fake")),
            execution_id=exec_id,
            url=f"https://fake.local/runs/{exec_id}",
            started_at=time.time(),
            estimated_cost_usd=self.estimate_cost_usd(req.tasks, 60.0, req.target_config),
        )

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        self._polls[handle.execution_id] = self._polls.get(handle.execution_id, 0) + 1
        tick = self._polls[handle.execution_id]
        if self.infra_error is not None:
            return BurstPoll(
                done=True,
                failed_infrastructure=True,
                infra_error=self.infra_error,
                cursor=dict(cursor),
            )
        exit_line = format_exit_line(self.exit_code, [], handle.run_id) + "\n"
        full_log = "".join(self.log_lines) + exit_line
        offset = cursor.get("run", 0)
        chunk = full_log[offset:]
        new_cursor = {"run": len(full_log)}

        if self.hang_after_exit_line:
            return BurstPoll(
                done=False,
                tasks={"run": TaskOutcome(key="run", done=False)},
                log_chunks={"run": chunk} if chunk else {},
                cursor=new_cursor,
            )

        done = tick >= 1
        return BurstPoll(
            done=done,
            tasks={
                "run": TaskOutcome(
                    key="run",
                    done=done,
                    exit_code=self.exit_code if done else None,
                    duration_seconds=1.25 if done else None,
                )
            },
            log_chunks={"run": chunk} if chunk else {},
            cursor=new_cursor,
            measured_cost_usd=self.measured_cost_usd if done else None,
        )

    def fetch_artifacts(
        self,
        handle: BurstHandle,
        dest_dir: Path,
        target_config: Mapping[str, Any],
    ) -> None:
        dest_dir.mkdir(parents=True, exist_ok=True)
        tree = self._trees.get(handle.execution_id, "")
        (dest_dir / "tree.txt").write_text(f"{tree}\n", encoding="utf-8")
        (dest_dir / "run.json").write_text(
            json.dumps({"exit_code": self.exit_code, "tree": tree, "duration_seconds": 1.25})
            + "\n",
            encoding="utf-8",
        )

    def cancel(
        self,
        handle: BurstHandle,
        target_config: Mapping[str, Any],
    ) -> None:
        self.cancelled_handles.append(handle)
