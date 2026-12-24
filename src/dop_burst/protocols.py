"""Plugin protocols and canonical domain models for dop-burst."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field

CONTRACT_VERSION = "1.5"

SLOT_WAIT_EXIT = 76
REMOTE_FAILED_EXIT = 78
CANCELLED_EXIT = 79
TIMEOUT_EXIT = 124
WATCHDOG_GRACE_SECONDS = 30.0
# What a run needs beside its command: unpacking, `prepare_cmd`, cleanup and artifact upload
SETUP_RESERVE_SECONDS = 600
# How long past the task timeout the core waits for a remote run before it gives up
RUN_RESERVE_SECONDS = 1800


class TaskSpec(BaseModel):
    """One command task executed inside a burst job.

    A backend starts `cmd` in the root of the unpacked workspace. For a call from a subdirectory,
    `cmd` is a POSIX `sh` script that changes into it first.
    """

    model_config = ConfigDict(extra="forbid")

    key: str = "run"
    cmd: list[str]
    cpus: int = Field(default=4, ge=1)
    memory_gib: int = Field(default=8, ge=1)
    timeout_seconds: int = Field(default=1800, ge=1)
    env: dict[str, str] = Field(default_factory=dict)


class WorkspaceBundle(BaseModel):
    """Packaged git working-tree snapshot and cryptographic tree hash."""

    model_config = ConfigDict(extra="forbid")

    repo_id: str
    base_sha: str | None = None
    base_archive_path: Path | None = None
    overlay_archive_path: Path
    deleted_paths: list[str] = Field(default_factory=list)
    expected_tree: str


class BurstJobRequest(BaseModel):
    """Request handed to a BurstBackend to start one remote execution.

    The wrapper of every task writes `run_id` into its exit line, and only such a line counts.
    """

    model_config = ConfigDict(extra="forbid")

    run_id: str
    title: str
    bundle: WorkspaceBundle
    tasks: list[TaskSpec]
    prepare_cmd: list[str] | None = None
    image: str | None = None
    target_config: dict[str, Any] = Field(default_factory=dict)


class BurstHandle(BaseModel):
    """Opaque handle to a started remote execution, persisted in remote.json for resume.

    `meta["reserve_seconds"]` replaces `RUN_RESERVE_SECONDS` for an execution that may
    rightly outlast it, such as one the provider retries.
    `meta["cpus"]` and `meta["memory_gib"]` name the largest task where it differs from the
    target's size; the cost ledger records them.
    """

    model_config = ConfigDict(extra="forbid")

    run_id: str
    backend: str
    target: str
    execution_id: str
    url: str | None = None
    started_at: float
    estimated_cost_usd: float
    meta: dict[str, Any] = Field(default_factory=dict)


class TaskOutcome(BaseModel):
    """Observed state of one task inside a burst execution."""

    model_config = ConfigDict(extra="forbid")

    key: str
    done: bool
    exit_code: int | None = None
    wrapper_exit_code: int | None = None
    wrapper_exit_at: float | None = None
    duration_seconds: float | None = None
    error: str | None = None


class BurstPoll(BaseModel):
    """Result of one poll tick against a running BurstHandle.

    `poll_error` says that the provider could not be read, so the poll tells nothing
    about the run; raising from `BurstBackend.poll` means the same.
    """

    model_config = ConfigDict(extra="forbid")

    done: bool
    failed_infrastructure: bool = False
    infra_error: str | None = None
    poll_error: str | None = None
    tasks: dict[str, TaskOutcome] = Field(default_factory=dict)
    log_chunks: dict[str, str] = Field(default_factory=dict)
    cursor: dict[str, int] = Field(default_factory=dict)
    measured_cost_usd: float | None = None


class ExternalCostReading(BaseModel):
    """Spend reported directly by an external provider's billing API."""

    model_config = ConfigDict(extra="forbid")

    day_usd: float = 0.0
    week_usd: float = 0.0
    month_usd: float | None = None


class BurstBackend(Protocol):
    """Protocol every burst backend plugin implements under `dop.burst.backends`.

    Attributes:
        name: Unique backend identifier referenced by `target.backend` in `policy.yaml`.
        contract_version: Plugin API version (`MAJOR.MINOR`) checked against `CONTRACT_VERSION`.
    """

    name: str
    contract_version: str

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        """Estimate gross USD cost for running `tasks` for `expected_seconds`.

        The cost brake and the runs in flight count this value, so it is never below the size
        and number of tasks `start` launches for the same input.
        To route and to book a run, the core adds to the target options `cwd` (the repository
        root) and, for a `--definition` run, `custom_definition` and `definition_init`, which
        decide what starts instead of `tasks`.

        Args:
            tasks: Task specifications to size and price.
            expected_seconds: Expected wall duration in seconds.
            target_config: Backend-specific target options from `policy.yaml`.

        Returns:
            Estimated gross cost in USD.

        Raises:
            ValueError: If what starts cannot be sized; the core then skips the target.
        """
        ...

    def start(self, req: BurstJobRequest) -> BurstHandle:
        """Start a remote execution and return its persistent handle.

        A cancel signal does not break off `start`: the core cancels the returned handle.
        A provider CLI that launches the execution runs in a session of its own, so that a
        signal to the caller's process group leaves it to report the execution.

        Args:
            req: Bundled workspace, task list, and target options.

        Returns:
            Handle persisted in `remote.json` for polling, cancellation, and resume.
        """
        ...

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        """Poll execution status and incremental log output since `cursor`.

        Args:
            handle: Handle returned by `start`.
            cursor: Per-task byte or line offsets from the previous poll.
            target_config: Backend-specific target options.

        Returns:
            Current task outcomes, new log chunks, updated cursor, and completion flag.
        """
        ...

    def fetch_artifacts(
        self,
        handle: BurstHandle,
        dest_dir: Path,
        target_config: Mapping[str, Any],
    ) -> None:
        """Download completed task artifacts into `dest_dir`.

        Args:
            handle: Handle of the finished execution.
            dest_dir: Local destination directory (primary task in root, others in `task-<key>/`).
            target_config: Backend-specific target options.
        """
        ...

    def cancel(
        self,
        handle: BurstHandle,
        target_config: Mapping[str, Any],
    ) -> None:
        """Cancel an in-flight remote execution so billing stops promptly.

        The command stops running and writes no more.
        The request leaves this machine at once: the caller of `dop-burst` kills it 10 seconds
        after its signal, and the core waits 8 seconds at most for this call, which runs on a
        thread of its own.

        Args:
            handle: Handle of the running execution.
            target_config: Backend-specific target options.
        """
        ...
