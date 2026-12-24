"""The estimate of a `--definition` run covers every task the file starts, at the file's size."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from dop_burst.plugin import TaskSpec
from dop_burst.policy import BurstPolicy, CostLimits, TargetPolicy
from dop_burst.runner import decide_route
from dop_burst_rwx.backend import RwxBurstBackend

GP, CO, MO = 0.000070, 0.000062, 0.000092
SECONDS = 600.0


def _estimate(tmp_path: Path, definition: str, *init: str) -> float:
    path = tmp_path / "probe.yml"
    path.write_text(definition, encoding="utf-8")
    config: dict[str, Any] = {
        "cwd": str(tmp_path),
        "custom_definition": str(path),
        "definition_init": list(init),
    }
    return RwxBurstBackend().estimate_cost_usd(
        [TaskSpec(cmd=["true"], cpus=4)], SECONDS, config
    )


def _usd(vcpu_rate_sum: float) -> Any:
    return pytest.approx(SECONDS * vcpu_rate_sum, abs=1e-5)


def test_every_task_counts_at_the_size_the_file_asks_for(tmp_path: Path) -> None:
    definition = """
tasks:
  - key: code
    call: git/clone 2.4.1
  - key: unit
    runner: {cpus: 16}
    run: "true"
  - key: types
    runner: {memory: 32gb}
    run: "true"
"""
    assert _estimate(tmp_path, definition) == _usd(2 * GP + 16 * CO + 4 * MO)


def test_defaults_init_parameters_and_parallel_tasks(tmp_path: Path) -> None:
    definition = """
on:
  cli:
    init:
      cpus: "4"
      shards: "2"
defaults:
  runner: {cpus: 8}
tasks:
  - key: shards
    parallel: ${{ init.shards }}
    run: "true"
  - key: matrix
    parallel:
      matrix: {os: [a, b, c], arch: [x, y]}
    runner: {cpus: "${{ init.cpus }}"}
    run: "true"
  - key: dynamic
    parallel: ${{ tasks.plan.values.total }}
    run: "true"
"""
    assert _estimate(tmp_path, definition) == _usd(2 * 8 * CO + 6 * 4 * CO + 16 * 8 * CO)
    assert _estimate(tmp_path, definition, "shards=5", "cpus=32") == _usd(
        5 * 8 * CO + 6 * 32 * CO + 16 * 8 * CO
    )


def test_an_embedded_run_counts_its_own_tasks(tmp_path: Path) -> None:
    (tmp_path / ".rwx").mkdir()
    (tmp_path / ".rwx" / "inner.yml").write_text(
        'tasks:\n  - key: a\n    runner: {cpus: "${{ init.n }}"}\n    run: "true"\n',
        encoding="utf-8",
    )
    definition = """
tasks:
  - key: nested
    parallel: 3
    call: ${{ run.dir }}/inner.yml
    init: {n: "8"}
"""
    assert _estimate(tmp_path, definition) == _usd(3 * 8 * CO)


@pytest.mark.parametrize(
    "task",
    [
        'runner: {cpus: "${{ tasks.plan.values.cpus }}"}\n    run: "true"',
        "run: |\n      echo more > $RWX_DYNAMIC_TASKS/more.yml",
        "call: ${{ tasks.plan.artifacts.definition }}",
    ],
)
def test_a_definition_that_cannot_be_sized_has_no_estimate(tmp_path: Path, task: str) -> None:
    with pytest.raises(ValueError, match="cannot"):
        _estimate(tmp_path, f"tasks:\n  - key: a\n    {task}\n")


@pytest.mark.parametrize(("day_usd", "place"), [(2.0, "remote"), (1.0, "local")])
def test_the_cost_brake_sees_the_definition(tmp_path: Path, day_usd: float, place: str) -> None:
    path = tmp_path / "probe.yml"
    path.write_text(
        'tasks:\n  - key: a\n    parallel: 4\n    runner: {cpus: 16}\n    run: "true"\n',
        encoding="utf-8",
    )
    target = TargetPolicy(
        backend="rwx",
        cpus=4,
        limits=CostLimits(day_usd=day_usd, week_usd=9.0, month_usd=9.0),
        options={"skip_billing_api": True},
    )

    decision = decide_route(
        policy=BurstPolicy(targets={"rwx": target}),
        cmd=["true"],
        repo_id="r",
        cache_dir=tmp_path / "cache",
        cwd=tmp_path,
        mode_override="always",
        custom_definition=path,
        backend_loader=lambda _: RwxBurstBackend(),
    )

    # 4 tasks of 16 vCPUs for the 300 s expected without history
    assert decision.place == place, decision.reason
