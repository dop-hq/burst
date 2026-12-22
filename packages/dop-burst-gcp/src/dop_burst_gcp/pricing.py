"""Conservative gross pricing model for Google Cloud Run Jobs (europe-west3)."""

from __future__ import annotations

# Conservative gross list prices (ignoring Always-Free tier so cost brake never underestimates)
USD_PER_VCPU_SECOND = 0.000024
USD_PER_GIB_SECOND = 0.0000025
# Cloud Run Jobs bill the whole instance lifetime, at least one minute per started task
MIN_BILLED_SECONDS = 60.0


def cost_for(cpus: int, memory_gib: int, duration_seconds: float) -> float:
    """Gross USD estimate for one Cloud Run Job task."""
    secs = max(MIN_BILLED_SECONDS, duration_seconds)
    return round(secs * (cpus * USD_PER_VCPU_SECOND + memory_gib * USD_PER_GIB_SECOND), 6)
