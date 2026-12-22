"""Tests for cost ledger, 3-tier spend brake (day/week/month), and exec meta export."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dop_burst.cost import (
    EXEC_META_FILE_ENV,
    CostEntry,
    CostSummary,
    check_cost_brake,
    record_cost,
    summarize_costs,
    write_exec_meta,
)
from dop_burst.policy import CostLimits


def test_cost_summary_windows_and_month_cap(tmp_path: Path) -> None:
    now = datetime(2026, 12, 15, 14, 0, tzinfo=UTC)
    entries = [
        CostEntry(
            timestamp=(now - timedelta(hours=2)).isoformat(),
            run_id="r1",
            target="gcp-ultra",
            backend="gcp",
            cost_usd=2.0,
            duration_seconds=100.0,
            cpus=4,
            memory_gib=8,
            exit_code=0,
        ),
        CostEntry(
            timestamp=(now - timedelta(days=3)).isoformat(),
            run_id="r2",
            target="gcp-ultra",
            backend="gcp",
            cost_usd=5.0,
            duration_seconds=200.0,
            cpus=4,
            memory_gib=8,
            exit_code=0,
        ),
        CostEntry(
            timestamp=(now - timedelta(days=10)).isoformat(),
            run_id="r3",
            target="gcp-ultra",
            backend="gcp",
            cost_usd=27.5,
            duration_seconds=900.0,
            cpus=8,
            memory_gib=16,
            exit_code=0,
        ),
    ]
    for e in entries:
        record_cost(tmp_path, e)

    summary = summarize_costs(tmp_path, target="gcp-ultra", in_flight_usd=0.4, now=now)
    assert summary.day_usd == 2.0
    assert summary.week_usd == 7.0
    assert summary.month_usd == 34.5
    assert summary.in_flight_usd == 0.4

    limits = CostLimits(day_usd=3.0, week_usd=10.0, month_usd=35.0)
    assert check_cost_brake(limits, summary, 0.05) is None
    blocked = check_cost_brake(limits, summary, 0.2)
    assert blocked is not None and "month limit reached" in blocked


def test_zero_limit_blocks_immediately() -> None:
    limits = CostLimits(day_usd=3.0, week_usd=10.0, month_usd=0.0)
    blocked = check_cost_brake(limits, CostSummary(), 0.001)
    assert blocked is not None and "$0.00" in blocked


def test_write_exec_meta_for_dop_flow(tmp_path: Path) -> None:
    meta_file = tmp_path / "exec-meta.json"
    write_exec_meta(
        cost_usd=0.0042,
        backend="gcp",
        target="gcp-ultra",
        run_id="run-123",
        duration_seconds=12.5,
        env={EXEC_META_FILE_ENV: str(meta_file)},
    )
    data = json.loads(meta_file.read_text(encoding="utf-8"))
    assert data["cost_usd"] == 0.0042
    assert data["backend"] == "gcp"
    assert data["duration_ms"] == 12500
