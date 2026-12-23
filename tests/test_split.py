"""Remote runs are spread over targets by `burst.split`."""

from __future__ import annotations

import os
import time
from collections.abc import Sequence
from pathlib import Path

import pytest
from pydantic import ValidationError

from dop_burst.policy import BurstPolicy, BurstRoute, CostLimits, TargetPolicy
from dop_burst.runner import RouteDecision, decide_route
from dop_burst.slots import ActiveRun, FinishedRun, record_finished_run, register_active_run
from dop_burst.testing import FakeBurstBackend


def _policy(
    split: dict[str, int] | None = None,
    *,
    gcp_day_usd: float = 3.0,
    second_opt_in: bool = False,
    prefer: Sequence[str] = ("gcp", "rwx"),
) -> BurstPolicy:
    return BurstPolicy(
        targets={
            "gcp": TargetPolicy(backend="fake", limits=CostLimits(day_usd=gcp_day_usd)),
            "rwx": TargetPolicy(backend="fake", opt_in=second_opt_in),
        },
        routes={"default": BurstRoute(mode="always", prefer=list(prefer))},
        split=split or {},
    )


def _decide(policy: BurstPolicy, cache: Path, target: str | None = None) -> RouteDecision:
    return decide_route(
        policy=policy,
        cmd=["pytest"],
        repo_id="r",
        cache_dir=cache,
        target_override=target,
        backend_loader=lambda _: FakeBurstBackend(),
    )


def _finished(cache: Path, index: int, target: str, *, exit_code: int = 0) -> None:
    record_finished_run(
        cache,
        FinishedRun(
            run_id=f"run-{index}",
            pid=1,
            mode="remote",
            label="t",
            cwd=".",
            cmd=["pytest"],
            started_at=1000.0 + index,
            ended_at=1001.0 + index,
            waited_seconds=0.0,
            duration_seconds=1.0,
            workers=0,
            target=target,
            exit_code=exit_code,
        ),
    )


def _sequence(policy: BurstPolicy, cache: Path, count: int) -> list[str]:
    picked: list[str] = []
    for index in range(count):
        decision = _decide(policy, cache)
        assert decision.target_name is not None
        picked.append(decision.target_name)
        _finished(cache, index, decision.target_name)
    return picked


def test_split_spreads_remote_runs_two_to_one(tmp_path: Path) -> None:
    picked = _sequence(_policy({"gcp": 2, "rwx": 1}), tmp_path, 9)
    for start in range(len(picked) - 2):
        assert sorted(picked[start : start + 3]) == ["gcp", "gcp", "rwx"]
    assert picked[0] == "gcp"


def test_without_split_the_prefer_order_holds(tmp_path: Path) -> None:
    assert _sequence(_policy(), tmp_path, 4) == ["gcp"] * 4


def test_deciding_alone_does_not_shift_the_split(tmp_path: Path) -> None:
    policy = _policy({"gcp": 2, "rwx": 1})
    assert {_decide(policy, tmp_path).target_name for _ in range(5)} == {"gcp"}


def test_a_long_backlog_is_not_caught_up(tmp_path: Path) -> None:
    for index in range(20):
        _finished(tmp_path, index, "gcp")
    policy = _policy({"gcp": 2, "rwx": 1})
    picked: list[str | None] = []
    for index in range(20, 23):
        picked.append(_decide(policy, tmp_path).target_name)
        _finished(tmp_path, index, str(picked[-1]))
    assert picked == ["rwx", "gcp", "gcp"]


def test_failed_remote_runs_count(tmp_path: Path) -> None:
    for index, target in enumerate(["gcp", "gcp"]):
        _finished(tmp_path, index, target)
    _finished(tmp_path, 2, "rwx", exit_code=78)
    assert _decide(_policy({"gcp": 2, "rwx": 1}), tmp_path).target_name == "gcp"


def test_a_live_remote_run_counts(tmp_path: Path) -> None:
    register_active_run(
        tmp_path,
        ActiveRun(
            run_id="live",
            pid=os.getppid(),
            mode="remote",
            cmd=["pytest"],
            cwd=".",
            started_at=time.time(),
            target="gcp",
        ),
    )
    assert _decide(_policy({"gcp": 2, "rwx": 1}), tmp_path).target_name == "rwx"


def test_a_braked_pick_falls_through(tmp_path: Path) -> None:
    policy = _policy({"gcp": 2, "rwx": 1}, gcp_day_usd=0.0)
    assert _sequence(policy, tmp_path, 3) == ["rwx"] * 3


def test_an_opt_in_target_takes_no_share(tmp_path: Path) -> None:
    policy = _policy({"gcp": 2, "rwx": 1}, second_opt_in=True)
    assert _sequence(policy, tmp_path, 4) == ["gcp"] * 4


def test_a_named_target_ignores_the_split(tmp_path: Path) -> None:
    for index in range(2):
        _finished(tmp_path, index, "gcp")
    policy = _policy({"gcp": 2, "rwx": 1})
    assert _decide(policy, tmp_path, target="gcp").target_name == "gcp"


@pytest.mark.parametrize("share", [0, -1])
def test_a_share_is_a_positive_integer(share: int) -> None:
    with pytest.raises(ValidationError):
        BurstPolicy(split={"gcp": share})
