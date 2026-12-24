"""RWX Compute-Optimized runner sizing, dynamic timeouts, and 60s minimum-billed pricing."""

from __future__ import annotations

import math

RWX_RUNNER_SIZES: tuple[int, ...] = (2, 4, 8, 16, 32, 64)
E2E_MIN_CPUS = 2
E2E_MAX_CPUS = 8
MIN_TIMEOUT_MINUTES = 10

# Compute Optimized (2 GB/vCPU, requested via `cpus` without `memory`) is faster and cheaper
# than General Purpose ($0.000070/vCPU-s) for both Vitest and Playwright workloads.
USD_PER_VCPU_SECOND_CO = 0.000062
USD_PER_VCPU_SECOND_GP = 0.000070
USD_PER_VCPU_SECOND_MO = 0.000092
RWX_MIN_BILLED_SECONDS = 60.0
NO_HISTORY_USD = 0.50


def fit_rwx_cpus(requested: int, *, task_key: str = "run") -> int:
    """Pick the smallest valid RWX runner size carrying `requested` (e2e capped at 8 vCPUs)."""
    target = max(E2E_MIN_CPUS, requested)
    if task_key == "e2e":
        target = min(target, E2E_MAX_CPUS)
    for size in RWX_RUNNER_SIZES:
        if size >= target:
            return size
    return RWX_RUNNER_SIZES[-1]


def rwx_timeout_minutes(timeout_seconds: int) -> int:
    """Convert task timeout to whole minutes with a 10-minute floor."""
    return max(MIN_TIMEOUT_MINUTES, math.ceil(timeout_seconds / 60.0))


def estimate_task_cost_usd(
    cpus: int,
    expected_seconds: float,
    *,
    task_key: str = "run",
) -> float:
    """Estimate Compute-Optimized USD cost with RWX's 60-second minimum bill per task."""
    fitted = fit_rwx_cpus(cpus, task_key=task_key)
    billed_s = max(RWX_MIN_BILLED_SECONDS, expected_seconds)
    return round(billed_s * fitted * USD_PER_VCPU_SECOND_CO, 6)
