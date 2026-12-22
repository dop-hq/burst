"""Fail-closed RWX billing reader (`rwx billing usage --json`) with month-boundary support."""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

from dop_burst.plugin import ExternalCostReading

BILLING_TIMEOUT_SECONDS = 20.0
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def read_rwx_billing(
    *,
    rwx_bin: str = "rwx",
    now: datetime | None = None,
    env: Mapping[str, str] | None = None,
    timeout_seconds: float = BILLING_TIMEOUT_SECONDS,
) -> ExternalCostReading:
    """Query `rwx billing usage --json` across current (and previous if needed) month.

    Fail-closed: any CLI error, timeout, malformed JSON, invalid date, or non-finite/empty
    cost raises `RuntimeError` so the caller never silently treats an unreadable bill as $0.00.
    """
    ref = now.astimezone(UTC) if now is not None else datetime.now(UTC)
    today = ref.strftime("%Y-%m-%d")
    week_from = (ref - timedelta(days=7)).strftime("%Y-%m-%d")
    month_from = ref.strftime("%Y-%m-01")
    current_month = today[:7]
    prev_month = week_from[:7]

    months = [current_month]
    if prev_month < current_month:
        months.insert(0, prev_month)

    merged_env = os.environ.copy()
    if env is not None:
        merged_env.update(env)

    all_days: list[object] = []
    for month in months:
        cmd = [rwx_bin, "billing", "usage", "--json"]
        if month != current_month:
            cmd.extend(["--month", month])
        try:
            proc = subprocess.run(
                cmd,
                env=merged_env,
                capture_output=True,
                text=True,
                timeout=timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"rwx billing timed out after {timeout_seconds:.0f}s") from exc
        except OSError as exc:
            raise RuntimeError(f"rwx billing failed to start: {exc}") from exc

        if proc.returncode != 0:
            err = (
                proc.stderr.strip().splitlines()[-1]
                if proc.stderr.strip()
                else f"exit {proc.returncode}"
            )
            raise RuntimeError(f"rwx billing failed ({err})")

        try:
            payload = json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            raise RuntimeError("rwx billing answered no JSON") from exc

        if not isinstance(payload, dict) or not isinstance(payload.get("Days"), list):
            raise RuntimeError("rwx billing answered no Days list")
        all_days.extend(payload["Days"])

    day_usd = 0.0
    week_usd = 0.0
    month_usd = 0.0
    seen_dates: dict[str, float] = {}

    for item in all_days:
        if not isinstance(item, dict):
            raise RuntimeError("rwx billing gave a non-object day entry")
        date_val = item.get("Date")
        if not isinstance(date_val, str) or not _DATE_RE.match(date_val):
            raise RuntimeError(f"rwx billing gave an unparseable date ({date_val!r})")
        raw_cost = item.get("CostInDollars")
        if raw_cost is None or (isinstance(raw_cost, str) and not raw_cost.strip()):
            raise RuntimeError(f"rwx billing gave no cost for {date_val}")
        try:
            cost = float(raw_cost)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"rwx billing gave non-numeric cost for {date_val}: {raw_cost!r}"
            ) from exc
        if not math.isfinite(cost) or cost < 0.0:
            raise RuntimeError(f"rwx billing gave invalid cost for {date_val}: {raw_cost!r}")
        seen_dates[date_val] = cost

    for date_val, cost in seen_dates.items():
        if date_val > today:
            continue
        if date_val == today:
            day_usd = cost
        if date_val >= week_from:
            week_usd += cost
        if date_val >= month_from:
            month_usd += cost

    return ExternalCostReading(
        day_usd=round(day_usd, 6),
        week_usd=round(week_usd, 6),
        month_usd=round(month_usd, 6),
    )
