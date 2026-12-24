"""Public plugin API for dop-burst backend adapters.

Backend plugins must import dop-burst symbols exclusively from this module.
"""

from __future__ import annotations

from dop_burst.bundle import unpack_and_verify_bundle
from dop_burst.policy import https_clone_url
from dop_burst.progress import PROGRESS_PREFIX
from dop_burst.protocols import (
    CANCELLED_EXIT,
    CONTRACT_VERSION,
    REMOTE_FAILED_EXIT,
    RUN_RESERVE_SECONDS,
    SETUP_RESERVE_SECONDS,
    SLOT_WAIT_EXIT,
    TIMEOUT_EXIT,
    WATCHDOG_GRACE_SECONDS,
    BurstBackend,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    ExternalCostReading,
    TaskOutcome,
    TaskSpec,
    WorkspaceBundle,
)
from dop_burst.wrapper import (
    EXIT_LINE_PREFIX,
    MARK_ENV,
    build_wrapper_script,
    parse_exit_line,
)

__all__ = [
    "BurstBackend",
    "BurstHandle",
    "BurstJobRequest",
    "BurstPoll",
    "CANCELLED_EXIT",
    "CONTRACT_VERSION",
    "EXIT_LINE_PREFIX",
    "ExternalCostReading",
    "MARK_ENV",
    "PROGRESS_PREFIX",
    "REMOTE_FAILED_EXIT",
    "RUN_RESERVE_SECONDS",
    "SETUP_RESERVE_SECONDS",
    "SLOT_WAIT_EXIT",
    "TIMEOUT_EXIT",
    "TaskOutcome",
    "TaskSpec",
    "WATCHDOG_GRACE_SECONDS",
    "WorkspaceBundle",
    "build_wrapper_script",
    "https_clone_url",
    "parse_exit_line",
    "unpack_and_verify_bundle",
]
