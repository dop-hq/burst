"""What an RWX run definition starts: how many tasks, on which runner size.

Whatever cannot be read from the definition and its init parameters counts at its most, or
raises `ValueError` when there is no upper bound to count.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from dop_burst_rwx.sizing import (
    RWX_RUNNER_SIZES,
    USD_PER_VCPU_SECOND_CO,
    USD_PER_VCPU_SECOND_GP,
    USD_PER_VCPU_SECOND_MO,
)

# (GiB per vCPU, USD per vCPU second) of compute optimized, general purpose, memory optimized
_TIERS = (
    (2, USD_PER_VCPU_SECOND_CO),
    (4, USD_PER_VCPU_SECOND_GP),
    (8, USD_PER_VCPU_SECOND_MO),
)
_SIZES = (*RWX_RUNNER_SIZES, 96)
# What a task without `runner` gets
_DEFAULT_CPUS, _DEFAULT_MEMORY_GIB = 2, 8
# Tasks RWX generates at most for a dynamic `parallel`, without and with `tasks-limit`
_PARALLEL_LIMIT, _PARALLEL_MAX = 16, 256
_DEFAULT_DISK_GB = 50
_USD_PER_DISK_GB_SECOND = 0.0000025 / 50
_MAX_EMBEDDING = 5
_INIT = re.compile(r"\s*\$\{\{\s*init\.([\w-]+)\s*\}\}\s*")
_EMBEDDED = re.compile(r"\s*\$\{\{\s*run\.dir\s*\}\}/(.+?)\s*")


@dataclass(frozen=True)
class BilledTasks:
    """`count` tasks of one runner size."""

    count: int
    cpus: int
    memory_gib: int
    usd_per_second: float  # of one task


def _resolve(value: Any, init: Mapping[str, str]) -> Any:
    """`value` with an init parameter filled in; `None` for any other expression."""
    if not isinstance(value, str) or "${{" not in value:
        return value
    found = _INIT.fullmatch(value)
    given = init.get(found[1]) if found else None
    return None if given is None or "${{" in given else given


def _number(value: Any, what: str, init: Mapping[str, str]) -> float:
    found = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*(?:gi?b)?\s*", str(_resolve(value, init)), re.I)
    if found is None:
        raise ValueError(f"cannot read {what} from `{value}`")
    return float(found[1])


def _runner(task: Mapping[str, Any]) -> Mapping[str, Any]:
    spec = task.get("runner", task.get("agent")) or {}
    if not isinstance(spec, dict):
        raise ValueError(f"cannot read a runner size from `{spec}`")
    return spec


def _size(key: str, spec: Mapping[str, Any], init: Mapping[str, str]) -> BilledTasks:
    """The cheapest runner that has the asked for vCPUs and memory."""
    if "gpu" in spec:
        raise ValueError(f"cannot price the GPU runner of task '{key}'")
    cpus = memory = 0.0
    if "cpus" in spec:
        cpus = _number(spec["cpus"], f"runner.cpus of task '{key}'", init)
    if "memory" in spec:
        memory = _number(spec["memory"], f"runner.memory of task '{key}'", init)
    if "cpus" not in spec and "memory" not in spec:
        cpus, memory = _DEFAULT_CPUS, _DEFAULT_MEMORY_GIB
    fitting = []
    for per_cpu, price in _TIERS:
        size = next((s for s in _SIZES if s >= cpus and s * per_cpu >= memory), None)
        if size is not None:
            fitting.append((size * price, size, size * per_cpu))
    if not fitting:
        raise ValueError(f"cannot find an RWX runner for task '{key}'")
    usd, size, size_memory = min(fitting)
    disk = _DEFAULT_DISK_GB
    if "disk" in spec:
        disk = math.ceil(_number(spec["disk"], f"runner.disk of task '{key}'", init))
    usd += max(0, disk - _DEFAULT_DISK_GB) * _USD_PER_DISK_GB_SECOND
    return BilledTasks(1, size, size_memory, usd)


def _values(value: Any, init: Mapping[str, str]) -> int | None:
    """Length of a list of `parallel` values, `None` when only the run can tell."""
    value = _resolve(value, init)
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    return len(value) if isinstance(value, list) else None


def _count(parallel: Any, init: Mapping[str, str]) -> int:
    """How many tasks a `parallel` key generates, at most when it is dynamic."""
    if parallel is None:
        return 1
    spec = parallel if isinstance(parallel, dict) else {"total": parallel}
    limit = _PARALLEL_LIMIT
    if "tasks-limit" in spec:
        given = str(_resolve(spec["tasks-limit"], init))
        limit = int(given) if given.isdigit() else _PARALLEL_MAX
    if "total" in spec:
        total = str(_resolve(spec["total"], init))
        return int(total) if total.isdigit() else limit
    if isinstance(spec.get("matrix"), dict):
        lengths = [_values(v, init) for v in spec["matrix"].values()]
        known = [n for n in lengths if n is not None]
        return math.prod(known) if len(known) == len(lengths) else limit
    if "values" in spec:
        found = _values(spec["values"], init)
        return limit if found is None else found
    raise ValueError(f"cannot count the tasks of `parallel: {parallel}`")


def billed_tasks(
    definition: str,
    *,
    init: Mapping[str, str],
    rwx_dir: Path,
    depth: int = 0,
) -> list[BilledTasks]:
    """Every task a run of `definition` starts.

    Args:
        definition: YAML text of the run definition.
        init: Parameters given with `--init`, ahead of the defaults under `on.cli.init`.
        rwx_dir: What `${{ run.dir }}` stands for.
        depth: How many embedded runs surround this one.

    Raises:
        ValueError: If a size or a number of tasks has no upper bound to read.
    """
    if depth > _MAX_EMBEDDING:
        raise ValueError("cannot size embedded runs nested that deeply")
    doc = yaml.safe_load(definition)
    if not isinstance(doc, dict) or not isinstance(doc.get("tasks"), list):
        raise ValueError("cannot size an RWX definition without a tasks list")
    # YAML 1.1 reads a bare `on` as true
    triggers = doc.get("on", doc.get(True)) or {}
    declared = (triggers.get("cli") or {}).get("init") or {}
    params = {**{str(k): str(v) for k, v in declared.items()}, **init}
    defaults = _runner(doc.get("defaults") or {})

    billed: list[BilledTasks] = []
    for index, task in enumerate(doc["tasks"]):
        if not isinstance(task, dict):
            raise ValueError("cannot size a task that is not a mapping")
        key = str(task.get("key", f"task-{index}"))
        outputs = task.get("outputs")
        if (isinstance(outputs, dict) and "dynamic-tasks" in outputs) or (
            "RWX_DYNAMIC_TASKS" in str(task.get("run", ""))
        ):
            raise ValueError(f"cannot count the dynamic tasks of task '{key}'")
        count = _count(task.get("parallel"), params)
        call = str(task.get("call", ""))
        if "${{" not in call:
            one = _size(key, {**defaults, **_runner(task)}, params)
            billed.append(BilledTasks(count, one.cpus, one.memory_gib, one.usd_per_second))
            continue
        embedded = _EMBEDDED.fullmatch(call)
        if embedded is None or not (rwx_dir / embedded[1]).is_file():
            raise ValueError(f"cannot read the embedded run of task '{key}': `{call}`")
        passed = {
            str(k): str(params.get(found[1], v) if (found := _INIT.fullmatch(str(v))) else v)
            for k, v in (task.get("init") or {}).items()
        }
        inner = billed_tasks(
            (rwx_dir / embedded[1]).read_text(encoding="utf-8"),
            init=passed,
            rwx_dir=rwx_dir,
            depth=depth + 1,
        )
        billed.extend(
            BilledTasks(count * t.count, t.cpus, t.memory_gib, t.usd_per_second) for t in inner
        )
    return billed
