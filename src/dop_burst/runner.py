"""Core burst runner: routing, slot queue, execution, attach/watchdog/resume/reuse, settlement."""

from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import nullcontext, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any, Literal

from dop_burst.bundle import (
    BundleError,
    compute_repo_id,
    create_workspace_bundle,
    digest_runner_files,
    git_toplevel,
)
from dop_burst.cancel import (
    Cancelled,
    CancelSignals,
    command_mark,
    end_command,
    send_cancel,
    wait_for_cancel,
)
from dop_burst.cost import (
    CostEntry,
    CostSummary,
    brake_lock,
    burst_cache_dir,
    check_cost_brake,
    record_cost,
    summarize_costs,
    write_exec_meta,
)
from dop_burst.plugins import load_backend
from dop_burst.policy import (
    DOP_BURST_ENV,
    BurstMode,
    BurstPolicy,
    TargetPolicy,
    check_allowed_origin,
)
from dop_burst.progress import PROGRESS_PREFIX, ProgressFilter, strip_progress_lines
from dop_burst.protocols import (
    CANCELLED_EXIT,
    REMOTE_FAILED_EXIT,
    RUN_RESERVE_SECONDS,
    SLOT_WAIT_EXIT,
    WATCHDOG_GRACE_SECONDS,
    BurstBackend,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    ExternalCostReading,
    TaskSpec,
)
from dop_burst.slots import (
    ActiveRun,
    FinishedRun,
    SlotGrant,
    SlotLost,
    SlotPushRequested,
    SlotWaitTimeout,
    acquire_local_slots,
    answer_push_mark,
    clear_cancel_mark,
    clear_push_mark,
    find_live_run,
    in_flight_cost_usd,
    list_active_runs,
    logs_dir,
    read_cancel_mark,
    read_expected_seconds,
    read_finished_runs,
    read_push_mark,
    record_finished_run,
    record_wall_seconds,
    register_active_run,
    unregister_active_run,
    update_active_run,
    workers_busy,
    write_cancel_mark,
    write_push_mark,
)
from dop_burst.wrapper import in_directory, parse_exit_line, spawn_exit_code

# The run a command was started by, and the call all runs of one group belong to
RUN_ID_ENV = "DOP_BURST_RUN_ID"
GROUP_ENV = "DOP_BURST_GROUP"
# The number of local worker slots granted to the run, as its command reads it
WORKERS_ENV = "DOP_BURST_WORKERS"
# Polls in a row that may fail to read the provider before the run is given up
MAX_UNREADABLE_POLLS = 10
DEFAULT_EXPECTED_SECONDS = 300.0
RESUME_MAX_AGE_SECONDS = 3600.0
PUSH_WAIT_SECONDS = 10.0
USAGE_EXIT = 2


class UsageError(ValueError):
    """A call that names something unknown or asks for tasks no verdict could cover."""


@dataclass(frozen=True)
class RouteDecision:
    """Resolved execution placement and human-readable explanation."""

    place: Literal["local", "remote"]
    reason: str
    target_name: str | None = None
    backend_name: str | None = None
    target_policy: TargetPolicy | None = None
    estimated_cost_usd: float = 0.0
    cost_summary: CostSummary | None = None
    # Local only because slots were free, which another run may take first
    slots_free: bool = False


def _default_run_id() -> str:
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    return f"{stamp}-{uuid.uuid4().hex[:6]}"


def _run_title(label: str | None, cmd_preview: str, cwd: Path) -> str:
    """Name a remote run in its provider's UI: `<label> · <branch> @ <sha>`, else by its command."""
    if not label:
        return f"dop-burst · {cwd.name} · {cmd_preview}"
    proc = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    branch = _current_branch(cwd)
    where = [cwd.name if branch in (None, "HEAD") else str(branch)]
    if proc.returncode == 0:
        where.append(f"@ {proc.stdout.strip()}")
    return f"{label} · {' '.join(where)}"


def _current_branch(cwd: Path) -> str | None:
    proc = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    name = proc.stdout.strip()
    return name or None


def _history_scope(repo_id: str, extra_tasks: list[TaskSpec] | None) -> str:
    """Scope of the duration history: a run with extra tasks is other work than one without.

    The scope stands in for the repository, so it separates entries kept by label as well.
    """
    return "+".join([repo_id, *sorted(t.key for t in extra_tasks or [])])


def _content_key(
    expected_tree: str,
    runner_files: str,
    rel_dir: str,
    tpol: TargetPolicy,
    prepare_cmd: list[str] | None,
    tasks: list[TaskSpec],
) -> str:
    """Hash every input of a remote run, so only an identical one is reused or re-attached."""
    payload = json.dumps(
        {
            "tree": expected_tree,
            "runner_files": runner_files,
            "dir": rel_dir,
            "backend": tpol.backend,
            "prepare_cmd": prepare_cmd,
            # They name the runner image, or the definition file that does
            "options": tpol.options,
            "tasks": [t.model_dump() for t in tasks],
        },
        sort_keys=True,
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def _remote_records_dir(cache_dir: Path) -> Path:
    return cache_dir / "remote-records"


def _find_resumable_handle(
    cache_dir: Path,
    content_key: str,
    target_name: str,
) -> tuple[BurstHandle, Path] | None:
    rec_dir = _remote_records_dir(cache_dir)
    if not rec_dir.is_dir():
        return None
    now = time.time()
    for file in sorted(rec_dir.glob("*.json"), reverse=True):
        try:
            raw = json.loads(file.read_text(encoding="utf-8"))
        except Exception:
            continue
        if raw.get("finished"):
            continue
        if raw.get("content_key") != content_key or raw.get("target") != target_name:
            continue
        if now - float(raw.get("saved_at", 0.0)) > RESUME_MAX_AGE_SECONDS:
            continue
        try:
            handle = BurstHandle.model_validate(raw["handle"])
            return handle, file
        except Exception:
            continue
    return None


def _find_finished_record(
    cache_dir: Path,
    content_key: str,
    target_name: str,
) -> tuple[BurstHandle, int, Path] | None:
    """Find a recent finished remote run for the same tree and tasks with cached artifacts."""
    rec_dir = _remote_records_dir(cache_dir)
    if not rec_dir.is_dir():
        return None
    now = time.time()
    for file in sorted(rec_dir.glob("*.json"), reverse=True):
        try:
            raw = json.loads(file.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not raw.get("finished"):
            continue
        if raw.get("content_key") != content_key or raw.get("target") != target_name:
            continue
        if now - float(raw.get("saved_at", 0.0)) > RESUME_MAX_AGE_SECONDS:
            continue
        exit_code = raw.get("exit_code")
        if not isinstance(exit_code, int) or exit_code in {REMOTE_FAILED_EXIT, CANCELLED_EXIT}:
            continue
        art_raw = raw.get("artifacts_dir")
        if not isinstance(art_raw, str) or not Path(art_raw).is_dir():
            continue
        try:
            handle = BurstHandle.model_validate(raw["handle"])
            return handle, exit_code, Path(art_raw)
        except Exception:
            continue
    return None


def _save_remote_record(
    cache_dir: Path,
    handle: BurstHandle,
    content_key: str,
    *,
    finished: bool = False,
    exit_code: int | None = None,
    artifacts_dir: Path | None = None,
) -> Path:
    rec_dir = _remote_records_dir(cache_dir)
    rec_dir.mkdir(parents=True, exist_ok=True)
    path = rec_dir / f"{handle.run_id}.json"
    payload: dict[str, Any] = {
        "content_key": content_key,
        "target": handle.target,
        "saved_at": time.time(),
        "finished": finished,
        "handle": handle.model_dump(),
    }
    if exit_code is not None:
        payload["exit_code"] = exit_code
    if artifacts_dir is not None:
        payload["artifacts_dir"] = str(artifacts_dir)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


# Files a run writes into its artifacts directory, at the root and per further task
_RUN_FILES = ("log.txt", "run.json", "tree.txt")


def _publish_artifacts(art_dir: Path, out_dir: Path) -> None:
    """Copy a run's artifacts to `out_dir`, replacing what an earlier run left there."""
    for folder in (out_dir, *out_dir.glob("task-*")):
        for name in _RUN_FILES:
            (folder / name).unlink(missing_ok=True)
    shutil.copytree(art_dir, out_dir, dirs_exist_ok=True, ignore_dangling_symlinks=True)


def _tested_tree(task_dir: Path) -> str:
    """The tree a task's runner reports it tested, empty without a report."""
    try:
        return (task_dir / "tree.txt").read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return ""


def verdict_of(codes: list[int | None]) -> int:
    """Overall verdict across tasks: first non-zero wins, 0 only if every task is 0, else 78."""
    for code in codes:
        if isinstance(code, int) and code != 0:
            return code
    if codes and all(code == 0 for code in codes):
        return 0
    return REMOTE_FAILED_EXIT


def _merge_external_cost(
    summary: CostSummary,
    ext: ExternalCostReading | None,
) -> CostSummary:
    if ext is None:
        return summary
    return CostSummary(
        day_usd=round(max(summary.day_usd, ext.day_usd), 6),
        week_usd=round(max(summary.week_usd, ext.week_usd), 6),
        month_usd=round(
            max(
                summary.month_usd, ext.month_usd if ext.month_usd is not None else summary.month_usd
            ),
            6,
        ),
        in_flight_usd=summary.in_flight_usd,
    )


def _split_order(
    policy: BurstPolicy,
    candidates: list[str],
    cache_dir: Path,
) -> list[str]:
    """Order the targets of `burst.split` by how far each is below its share.

    Only the last `sum(shares) - 1` remote runs count, so a target that was skipped or
    had all runs for a while is not caught up on. The other candidates keep their place.
    """
    shares = {
        name: policy.split[name]
        for name in candidates
        if name in policy.split and name in policy.targets and not policy.targets[name].opt_in
    }
    if len(shares) < 2:
        return candidates
    divisor = math.gcd(*shares.values())
    shares = {name: share // divisor for name, share in shares.items()}
    total = sum(shares.values())

    started: dict[str, tuple[float, str]] = {}
    for done in read_finished_runs(cache_dir):
        if done.mode == "remote" and done.target in shares:
            started[done.run_id] = (done.started_at, done.target)
    for live in list_active_runs(cache_dir):
        if live.mode == "remote" and live.target in shares:
            started[live.run_id] = (live.started_at, live.target)
    recent = [target for _, target in sorted(started.values())][-(total - 1) :]

    def _deficit(name: str) -> float:
        return shares[name] * (len(recent) + 1) / total - recent.count(name)

    ranked = iter(sorted((n for n in candidates if n in shares), key=_deficit, reverse=True))
    return [next(ranked) if name in shares else name for name in candidates]


def _check_names(
    policy: BurstPolicy,
    route_name: str | None,
    target_override: str | None,
    broken_reason: str | None,
) -> None:
    """Refuse a target or route name the policy does not define."""
    configured = ", ".join(policy.targets) or "none"
    if target_override is not None and target_override not in policy.targets:
        raise UsageError(f"unknown target '{target_override}' (configured: {configured})")
    # A broken policy layer can hide the routes it adds, and such a run stays local anyway
    if broken_reason:
        return
    name = route_name or policy.default_route
    route = policy.routes.get(name)
    if route is None:
        # Targets need no `routes` section: the route "default" then takes them all
        if name == "default":
            return
        available = ", ".join(policy.routes) or "none"
        raise UsageError(f"unknown route '{name}' (configured: {available})")
    if target_override is None:
        for entry in route.prefer:
            if entry not in policy.targets:
                raise UsageError(
                    f"unknown target '{entry}' in route '{name}' (configured: {configured})"
                )


def _check_extra_tasks(extra_tasks: list[TaskSpec], custom_definition: Path | None) -> None:
    """Refuse extra tasks whose results could not all enter the verdict."""
    if extra_tasks and custom_definition is not None:
        raise UsageError("--definition runs its own tasks, so it takes no --extra-task")
    seen = {"run"}
    for task in extra_tasks:
        if task.key in seen:
            raise UsageError(f"task key '{task.key}' is taken; every task needs a key of its own")
        seen.add(task.key)


def decide_route(
    *,
    policy: BurstPolicy,
    cmd: list[str],
    repo_id: str,
    cache_dir: Path,
    cwd: Path | None = None,
    extra_tasks: list[TaskSpec] | None = None,
    mode_override: BurstMode | None = None,
    target_override: str | None = None,
    route_name: str | None = None,
    cpus_override: int | None = None,
    memory_override: int | None = None,
    timeout_minutes_override: int | None = None,
    workers_needed: int = 1,
    files_count: int | None = None,
    label: str | None = None,
    pushed: bool = False,
    force: bool = False,
    broken_reason: str | None = None,
    env: dict[str, str] | None = None,
    backend_loader: Callable[[str], BurstBackend] = load_backend,
    custom_definition: Path | None = None,
    definition_init: list[str] | None = None,
    run_id: str | None = None,
    reserve: Callable[[RouteDecision], None] | None = None,
) -> RouteDecision:
    """Decide whether to run locally or burst to a remote target, with a 1-line reason.

    `reserve` is called with a remote decision while no other run can pass the cost brake;
    it registers the run, so that the next one counts its estimate as in flight.

    Raises:
        UsageError: If the policy does not define the named target or route.
    """
    e = env if env is not None else dict(os.environ)
    _check_names(policy, route_name, target_override, broken_reason)
    if broken_reason:
        return RouteDecision(place="local", reason=broken_reason)

    forced = pushed and force
    if not forced and e.get(DOP_BURST_ENV) == "0":
        return RouteDecision(place="local", reason=f"{DOP_BURST_ENV}=0")

    route = policy.routes.get(route_name or policy.default_route)
    mode: BurstMode = mode_override or (route.mode if route is not None else "when-busy")

    if not forced and mode == "never":
        reason = "caller asked for local" if mode_override == "never" else "mode=never"
        return RouteDecision(place="local", reason=reason)

    history_id = _history_scope(repo_id, extra_tasks)
    expected_local_s = read_expected_seconds(
        cache_dir,
        history_id,
        cmd,
        "local",
        label=label,
        files_count=files_count,
    )
    if (
        not forced
        and mode == "when-busy"
        and policy.under_minutes > 0
        and expected_local_s is not None
        and expected_local_s < policy.under_minutes * 60.0
    ):
        return RouteDecision(
            place="local",
            reason=(
                f"expected ~{expected_local_s / 60.0:.1f} min locally "
                f"< under_minutes ({policy.under_minutes:.1f} min)"
            ),
        )

    if not forced and not pushed and mode == "when-busy":
        busy, free = workers_busy(
            cache_dir,
            policy.local_workers,
            workers_needed,
            label=label or "",
            expect_s=expected_local_s,
            exclude_pid=os.getpid(),
            exclude_run_id=run_id,
        )
        if not busy:
            return RouteDecision(
                place="local",
                slots_free=True,
                reason=(
                    f"workers free (need {workers_needed}, {free} free of {policy.local_workers})"
                ),
            )

    if target_override is not None:
        candidate_names = [target_override]
    elif route is not None and route.prefer:
        candidate_names = list(route.prefer)
    else:
        candidate_names = list(policy.targets.keys())
    if target_override is None:
        candidate_names = _split_order(policy, candidate_names, cache_dir)

    if not candidate_names:
        return RouteDecision(place="local", reason="no burst targets configured")

    rejection_reasons: list[str] = []
    expected_remote_s = (
        read_expected_seconds(
            cache_dir,
            history_id,
            cmd,
            "remote",
            label=label,
            files_count=files_count,
        )
        or expected_local_s
        or DEFAULT_EXPECTED_SECONDS
    )

    for name in candidate_names:
        tpol = policy.targets[name]
        if tpol.opt_in and target_override != name:
            rejection_reasons.append(f"{name}: opt_in (pass --target {name})")
            continue
        if cwd is not None and tpol.allowed_origins:
            ok_origin, origin_why = check_allowed_origin(cwd, tpol.allowed_origins)
            if not ok_origin:
                rejection_reasons.append(f"{name}: {origin_why}")
                continue
        try:
            backend = backend_loader(tpol.backend)
        except Exception as exc:
            rejection_reasons.append(f"{name}: {exc}")
            continue

        cpus = cpus_override or tpol.cpus
        mem = memory_override or tpol.memory_gib
        timeout_s = (timeout_minutes_override or tpol.timeout_minutes) * 60
        task = TaskSpec(
            key="run",
            cmd=cmd,
            cpus=cpus,
            memory_gib=mem,
            timeout_seconds=timeout_s,
        )
        all_tasks = [task, *(extra_tasks or [])]
        sizing = dict(tpol.options)
        if cwd is not None:
            # A definition names the tasks that start and their sizes.
            sizing["cwd"] = str(cwd)
        if custom_definition is not None:
            sizing["custom_definition"] = str(custom_definition.resolve())
            sizing["definition_init"] = list(definition_init or [])
        try:
            estimate = backend.estimate_cost_usd(all_tasks, expected_remote_s, sizing)
        except Exception as exc:
            rejection_reasons.append(f"{name}: no estimate ({exc})")
            continue

        # The provider is asked before the lock, which every other run waits for.
        ext_cost: object = None
        read_billed = getattr(backend, "read_billed_cost", None)
        if not forced and callable(read_billed):
            try:
                ext_cost = read_billed(tpol.options)
            except Exception as exc:
                rejection_reasons.append(f"{name}: billing failed ({exc})")
                continue

        with brake_lock(cache_dir) if reserve is not None else nullcontext():
            # In flight before the ledger: a run that ends in between counts twice, never not.
            in_flight = in_flight_cost_usd(cache_dir, target=name)
            summary = summarize_costs(cache_dir, target=name, in_flight_usd=in_flight)

            if not forced:
                if isinstance(ext_cost, ExternalCostReading):
                    summary = _merge_external_cost(summary, ext_cost)
                brake = check_cost_brake(tpol.limits, summary, estimate)
                if brake is not None:
                    rejection_reasons.append(f"{name}: {brake}")
                    continue

            prefix = "forced by operator; " if forced else ("moved by operator; " if pushed else "")
            decision = RouteDecision(
                place="remote",
                reason=(
                    f"{prefix}{tpol.backend}, {cpus} cpus / {mem} GiB, est. ~${estimate:.4f}; "
                    f"month ${summary.month_usd:.2f} / ${tpol.limits.month_usd:.2f}"
                ),
                target_name=name,
                backend_name=tpol.backend,
                target_policy=tpol,
                estimated_cost_usd=estimate,
                cost_summary=summary,
            )
            if reserve is not None:
                reserve(decision)
        return decision

    joined = "; ".join(rejection_reasons) or "no eligible target"
    return RouteDecision(place="local", reason=f"all remote targets skipped ({joined})")


def request_cancel(
    cache_dir: Path,
    *,
    identifier: str | None = None,
    branch: str | None = None,
    reason: str = "",
    policy: BurstPolicy | None = None,
    backend_loader: Callable[[str], BurstBackend] = load_backend,
) -> list[str]:
    """Request cancellation (exit 79) for one run or every live run on `branch`."""
    matches: list[ActiveRun] = []
    if identifier is not None:
        hit = find_live_run(cache_dir, identifier)
        if hit is not None:
            matches.append(hit)
    elif branch is not None:
        matches = [r for r in list_active_runs(cache_dir) if r.branch == branch]

    cancelled_ids: list[str] = []
    for run in matches:
        write_cancel_mark(cache_dir, run.run_id, reason=reason)
        # The run is told first: it cancels its execution itself and ends with 79.
        if run.pid > 0 and run.pid != os.getpid():
            try:
                os.kill(run.pid, signal.SIGTERM)
            except OSError:
                pass
        if run.mode == "remote" and run.backend and run.execution_id:
            try:
                tpol = policy.targets.get(run.target or "") if policy is not None else None
                backend = backend_loader(run.backend)
                handle = BurstHandle(
                    run_id=run.run_id,
                    backend=run.backend,
                    target=run.target or "",
                    execution_id=run.execution_id,
                    url=run.url,
                    started_at=run.started_at,
                    estimated_cost_usd=run.estimated_cost_usd,
                )
                backend.cancel(handle, tpol.options if tpol is not None else {})
            except Exception:
                pass
        cancelled_ids.append(run.run_id)
    return cancelled_ids


def push_waiting_run(
    cache_dir: Path,
    identifier: str,
    *,
    force: bool = False,
    wait_seconds: float = PUSH_WAIT_SECONDS,
    poll_seconds: float = 0.2,
) -> tuple[bool, str]:
    """Ask a waiting local run to leave the slot queue and burst remotely."""
    run = find_live_run(cache_dir, identifier)
    if run is None:
        return False, f"no live run matching '{identifier}'"
    if run.mode != "local" or run.state != "waiting":
        return False, f"run '{run.run_id}' is not waiting for local slots (state={run.state})"
    write_push_mark(cache_dir, run.run_id, force=force)
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        mark = read_push_mark(cache_dir, run.run_id)
        if mark is not None and "answer" in mark:
            clear_push_mark(cache_dir, run.run_id)
            answer = str(mark.get("answer"))
            reason = str(mark.get("reason", ""))
            if answer == "remote":
                return True, f"pushed {run.run_id} to remote ({reason})"
            return False, f"kept {run.run_id} waiting ({reason})"
        if find_live_run(cache_dir, run.run_id) is None:
            clear_push_mark(cache_dir, run.run_id)
            return False, f"run '{run.run_id}' ended before responding"
        time.sleep(poll_seconds)
    clear_push_mark(cache_dir, run.run_id)
    return False, f"run '{run.run_id}' did not respond within {wait_seconds:.0f}s"


def _write_std(name: Literal["stdout", "stderr"], text: str) -> None:
    """Echo `text`; once the reader of the stream is gone, discard what follows.

    A broken pipe must neither stop the draining of a command's output nor the
    polling of a remote run.
    """
    stream = getattr(sys, name)
    try:
        stream.write(text)
        stream.flush()
    except (OSError, ValueError):
        try:
            # Later writes and the flush at interpreter exit succeed into the void.
            devnull = os.open(os.devnull, os.O_WRONLY)
            os.dup2(devnull, stream.fileno())
            os.close(devnull)
        except (OSError, ValueError):
            pass


def _guarded(write: Callable[[str], None]) -> Callable[[str], None]:
    def _write(text: str) -> None:
        try:
            write(text)
        except (OSError, ValueError):
            pass

    return _write


def _cancel_suffix(reason: str | None) -> str:
    return f": {reason}" if reason else ""


def _run_local_with_cancel(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log_path: Path,
    run_id: str,
    cache_dir: Path,
    signals: CancelSignals,
    quiet: bool,
    err: Callable[[str], None],
    on_progress: Callable[[dict[str, Any]], None],
) -> int:
    """Execute a local subprocess in its own session, teeing its output to `log_path`.

    A cancel signal or a `.cancel` mark ends the command and its children and returns `79`.
    """
    log_path.parent.mkdir(parents=True, exist_ok=True)

    def _cancel_requested() -> bool:
        return signals.received or read_cancel_mark(cache_dir, run_id) is not None

    def _pump(proc: subprocess.Popen[bytes]) -> None:
        assert proc.stdout is not None
        progress = ProgressFilter(on_progress)
        with log_path.open("a", encoding="utf-8", buffering=1) as lf:
            for raw in iter(proc.stdout.readline, b""):
                text = progress.feed(raw.decode("utf-8", errors="replace"))
                if not text:
                    continue
                lf.write(text)
                lf.flush()
                if not quiet:
                    _write_std("stdout", text)

    mark = command_mark(run_id)
    cancelled = _cancel_requested()
    returncode = 0
    if not cancelled:
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=str(cwd),
                env={**env, mark: "1"},
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except OSError as exc:
            code = spawn_exit_code(exc, cmd, cwd, env)
            if code is None:
                raise
            msg = f"burst: cannot run {cmd[0]}: {exc.strerror}\n"
            with log_path.open("a", encoding="utf-8") as lf:
                lf.write(msg)
            err(msg)
            return code
        try:
            pump_thread = threading.Thread(target=_pump, args=(proc,), daemon=True)
            pump_thread.start()
            # The run lasts as long as anything holds the output open, and so does its cancel.
            while proc.poll() is None or pump_thread.is_alive():
                if _cancel_requested():
                    cancelled = True
                    break
                time.sleep(0.1)
        finally:
            if cancelled or proc.poll() is None:
                end_command(proc, mark)
        pump_thread.join(timeout=3.0)
        # Closing blocks while the pump still reads, as when a detached child holds the pipe.
        if proc.stdout is not None and not pump_thread.is_alive():
            with suppress(OSError):
                proc.stdout.close()
        returncode = int(proc.returncode or 0)

    if cancelled:
        msg = f"burst: cancelled by operator{_cancel_suffix(read_cancel_mark(cache_dir, run_id))}\n"
        with log_path.open("a", encoding="utf-8") as lf:
            lf.write(msg)
        err(msg)
        return CANCELLED_EXIT

    return returncode


def _start_task_section(log_path: Path, key: str, quiet: bool) -> None:
    """Head the output of a further task, on a line of its own."""
    text = f"── {key} task ──\n"
    logged = log_path.read_bytes() if log_path.is_file() else b""
    if logged and not logged.endswith(b"\n"):
        text = f"\n{text}"
    with log_path.open("a", encoding="utf-8") as lf:
        lf.write(text)
    if not quiet:
        _write_std("stdout", text)


def _run_local_tasks(
    tasks: list[TaskSpec],
    *,
    cwd: Path,
    env: dict[str, str],
    log_path: Path,
    run_id: str,
    cache_dir: Path,
    signals: CancelSignals,
    quiet: bool,
    err: Callable[[str], None],
    on_progress: Callable[[dict[str, Any]], None],
    workers: int,
) -> int:
    """Run every task one after another in the slots of the run, and judge them together.

    A cancel ends the remaining tasks and returns `79`.
    """
    codes: list[int | None] = []
    by_task: dict[str, dict[str, Any]] = {}

    def _progress(key: str, data: dict[str, Any]) -> None:
        by_task[key] = data
        on_progress({"tasks": dict(by_task)} if len(tasks) > 1 else data)

    def _cancel_requested() -> bool:
        return signals.received or read_cancel_mark(cache_dir, run_id) is not None

    # A run that holds no slot passes on no number, not even one it inherited.
    env = {name: value for name, value in env.items() if name != WORKERS_ENV}
    granted = {WORKERS_ENV: str(workers)} if workers else {}

    for index, task in enumerate(tasks):
        # A cancelled run heads no section; the call below reports the cancel and starts nothing.
        if index and not _cancel_requested():
            _start_task_section(log_path, task.key, quiet)
        code = _run_local_with_cancel(
            task.cmd,
            cwd=cwd,
            env={**env, **task.env, **granted},
            log_path=log_path,
            run_id=run_id,
            cache_dir=cache_dir,
            signals=signals,
            quiet=quiet,
            err=err,
            on_progress=partial(_progress, task.key),
        )
        if code == CANCELLED_EXIT and _cancel_requested():
            return CANCELLED_EXIT
        codes.append(code)
    return verdict_of(codes)


def execute_burst(
    *,
    cmd: list[str],
    cwd: Path,
    policy: BurstPolicy,
    extra_tasks: list[TaskSpec] | None = None,
    custom_definition: Path | None = None,
    definition_init: list[str] | None = None,
    mode_override: BurstMode | None = None,
    target_override: str | None = None,
    route_name: str | None = None,
    cpus_override: int | None = None,
    memory_override: int | None = None,
    timeout_minutes_override: int | None = None,
    workers_needed: int = 1,
    min_workers: int | None = None,
    wait_timeout_seconds: float = 3600.0,
    ignore_slots: bool = False,
    files_count: int | None = None,
    label: str | None = None,
    task_id: str | None = None,
    commit_run: bool = False,
    fresh: bool = False,
    extra_env: dict[str, str] | None = None,
    broken_reason: str | None = None,
    artifacts_out: Path | None = None,
    dry_run: bool = False,
    quiet: bool = False,
    poll_interval_seconds: float | None = None,
    slot_poll_seconds: float = 0.5,
    watchdog_grace_seconds: float = WATCHDOG_GRACE_SECONDS,
    env: dict[str, str] | None = None,
    cache_dir: Path | None = None,
    backend_loader: Callable[[str], BurstBackend] = load_backend,
    write_err: Callable[[str], None] | None = None,
    write_out: Callable[[str], None] | None = None,
) -> tuple[int, RouteDecision]:
    """Route and execute `cmd` and every extra task, locally or on a remote BurstBackend.

    An unknown target or route, and extra tasks no verdict could cover, return exit `2` before
    anything runs.
    """
    e = env if env is not None else dict(os.environ)
    if extra_env:
        e = {**e, **extra_env}
    cache = cache_dir if cache_dir is not None else burst_cache_dir(e)
    err = _guarded(write_err or partial(_write_std, "stderr"))
    out = _guarded(write_out or partial(_write_std, "stdout"))

    try:
        repo_root = git_toplevel(cwd)
        repo_id = compute_repo_id(repo_root)
    except BundleError:
        repo_root = cwd.resolve()
        repo_id = compute_repo_id(repo_root)

    run_label = label or (cmd[0] if cmd else "run")
    history_id = _history_scope(repo_id, extra_tasks)
    effective_task_id = task_id or e.get("DOP_TASK_ID") or e.get("BUILD_UNIT") or None
    branch = _current_branch(repo_root)

    if extra_env and extra_tasks:
        extra_tasks = [t.model_copy(update={"env": {**extra_env, **t.env}}) for t in extra_tasks]

    run_id = _default_run_id()
    outer_run_id = e.get(RUN_ID_ENV) or ""
    group = e.get(GROUP_ENV) or outer_run_id or run_id
    called_at = time.time()
    signals = CancelSignals()
    persistent_run_dir = logs_dir(cache) / run_id
    remote_note: ActiveRun | None = None
    remote_note_path: Path | None = None

    def _reserve(chosen: RouteDecision) -> None:
        """Register the remote run, whose estimate counts as in flight from here on."""
        nonlocal remote_note, remote_note_path
        assert chosen.target_name is not None and chosen.target_policy is not None
        # From its note on the run can be cancelled, so a signal must no longer kill it.
        signals.install()
        remote_note = ActiveRun(
            run_id=run_id,
            pid=os.getpid(),
            mode="remote",
            cmd=cmd,
            cwd=str(cwd),
            started_at=called_at,
            run_started_at=time.time(),
            workers=0,
            workers_needed=0,
            budget=policy.local_workers,
            state="running",
            label=run_label,
            task_id=effective_task_id,
            branch=branch,
            route_reason=chosen.reason,
            target=chosen.target_name,
            backend=chosen.target_policy.backend,
            estimated_cost_usd=chosen.estimated_cost_usd,
            log_path=str(persistent_run_dir / "artifacts" / "log.txt"),
            commit_run=commit_run,
            phase="bundling",
            group=group,
            expected_seconds=read_expected_seconds(
                cache, history_id, cmd, "remote", label=run_label, files_count=files_count
            ),
        )
        remote_note_path = register_active_run(cache, remote_note)

    try:
        _check_extra_tasks(extra_tasks or [], custom_definition)
        decision = decide_route(
            custom_definition=custom_definition,
            definition_init=definition_init,
            run_id=run_id,
            reserve=None if dry_run else _reserve,
            policy=policy,
            cmd=cmd,
            repo_id=repo_id,
            cache_dir=cache,
            cwd=repo_root,
            extra_tasks=extra_tasks,
            mode_override=mode_override,
            target_override=target_override,
            route_name=route_name,
            cpus_override=cpus_override,
            memory_override=memory_override,
            timeout_minutes_override=timeout_minutes_override,
            workers_needed=workers_needed,
            files_count=files_count,
            label=run_label,
            broken_reason=broken_reason,
            env=e,
            backend_loader=backend_loader,
        )
    except UsageError as exc:
        err(f"burst: {exc}\n")
        return USAGE_EXIT, RouteDecision(place="local", reason=str(exc))

    cmd_preview = " ".join(cmd[:4]) + (" …" if len(cmd) > 4 else "")
    dest_label = decision.target_name if decision.place == "remote" else "local"
    err(f"burst: {cmd_preview} -> {dest_label} ({decision.reason})\n")

    if dry_run:
        return 0, decision

    e = {**e, RUN_ID_ENV: run_id, GROUP_ENV: group}

    def _forward_progress(data: dict[str, Any]) -> None:
        # The run around this one reads its command's output, so it learns the progress there.
        if outer_run_id:
            out(f"{PROGRESS_PREFIX}{json.dumps(data, separators=(',', ':'))}\n")
    persistent_log = (
        (artifacts_out / "log.txt")
        if artifacts_out is not None
        else (persistent_run_dir / "log.txt")
    )

    facts: dict[str, Any] = {}

    def _record_done(
        *,
        mode: Literal["local", "remote"],
        exit_code: int,
        run_started_at: float | None,
        workers: int,
        cost_usd: float = 0.0,
        url: str | None = None,
        error: str = "",
    ) -> None:
        ended_at = time.time()
        waited = max(0.0, (run_started_at or ended_at) - called_at)
        dur = max(0.0, ended_at - (run_started_at or called_at))
        entry = FinishedRun(
            run_id=run_id,
            pid=os.getpid(),
            mode=mode,
            label=run_label,
            task_id=effective_task_id,
            branch=branch,
            cwd=str(cwd),
            cmd=cmd,
            started_at=called_at,
            run_started_at=run_started_at,
            ended_at=ended_at,
            waited_seconds=round(waited, 2),
            duration_seconds=round(dur, 2),
            workers=workers,
            target=decision.target_name,
            backend=decision.backend_name,
            route_reason=decision.reason,
            cost_usd=round(cost_usd, 6),
            exit_code=exit_code,
            url=url,
            log_path=str(persistent_log) if persistent_log.is_file() else None,
            commit_run=commit_run,
            error=error,
            group=group,
            **facts,
        )
        # The verdict stands, even when the history cannot take it
        try:
            record_finished_run(cache, entry)
        except OSError as exc:
            err(f"burst: warning: could not record the run in the history: {exc}\n")

    signals.install()

    if decision.place == "local":
        grant: SlotGrant | None = None
        note = ActiveRun(
            run_id=run_id,
            pid=os.getpid(),
            mode="local",
            cmd=cmd,
            cwd=str(cwd),
            started_at=called_at,
            workers=0 if ignore_slots else workers_needed,
            state="running" if ignore_slots else "waiting",
            label=run_label,
            task_id=effective_task_id,
            branch=branch,
            route_reason=decision.reason,
            workers_needed=workers_needed,
            budget=policy.local_workers,
            run_started_at=called_at if ignore_slots else None,
            wait_until=None if ignore_slots else (called_at + wait_timeout_seconds),
            log_path=str(persistent_log),
            commit_run=commit_run,
            group=group,
        )
        local_note_path = register_active_run(cache, note)
        moved_decision: RouteDecision | None = None

        def _decide_again(*, pushed: bool, force: bool) -> RouteDecision:
            nonlocal moved_decision
            cand = decide_route(
                custom_definition=custom_definition,
                definition_init=definition_init,
                run_id=run_id,
                reserve=_reserve,
                policy=policy,
                cmd=cmd,
                repo_id=repo_id,
                cache_dir=cache,
                cwd=repo_root,
                extra_tasks=extra_tasks,
                # A push overrides the mode of the call; a lost slot does not.
                mode_override=None if pushed else mode_override,
                target_override=target_override,
                route_name=route_name,
                cpus_override=cpus_override,
                memory_override=memory_override,
                timeout_minutes_override=timeout_minutes_override,
                workers_needed=workers_needed,
                files_count=files_count,
                label=run_label,
                pushed=pushed,
                force=force,
                broken_reason=broken_reason,
                env=e,
                backend_loader=backend_loader,
            )
            if cand.place == "remote":
                moved_decision = cand
            return cand

        def _on_slot_lost() -> bool:
            return _decide_again(pushed=False, force=False).place == "remote"

        def _on_push(force: bool) -> bool:
            cand = _decide_again(pushed=True, force=force)
            answer_push_mark(
                cache,
                run_id,
                answer="remote" if cand.place == "remote" else "local",
                reason=cand.reason,
            )
            if cand.place == "remote":
                return True
            err(f"burst: push stayed local ({cand.reason})\n")
            return False

        try:
            expected_local_s = read_expected_seconds(
                cache, history_id, cmd, "local", label=run_label, files_count=files_count
            )
            if not ignore_slots:
                try:
                    grant = acquire_local_slots(
                        cache,
                        run_id=run_id,
                        label=run_label,
                        budget=policy.local_workers,
                        need=workers_needed,
                        min_need=min_workers,
                        wait_timeout_s=wait_timeout_seconds,
                        poll_s=slot_poll_seconds,
                        expect_s=expected_local_s,
                        check_cancel=lambda: (
                            signals.received or read_cancel_mark(cache, run_id) is not None
                        ),
                        on_push_request=_on_push,
                        on_wait_log=err,
                        on_slot_lost=_on_slot_lost if decision.slots_free else None,
                    )
                except (SlotPushRequested, SlotLost):
                    assert moved_decision is not None
                    # The remote note has taken the place of the local one under the same run id.
                    decision = moved_decision
                    err(
                        f"burst: {cmd_preview} -> {decision.target_name} ({decision.reason})\n"
                    )
                    grant = None
                except SlotWaitTimeout as exc:
                    cancel_reason = read_cancel_mark(cache, run_id)
                    if signals.received or cancel_reason is not None:
                        err(f"burst: cancelled by operator{_cancel_suffix(cancel_reason)}\n")
                        _record_done(
                            mode="local",
                            exit_code=CANCELLED_EXIT,
                            run_started_at=None,
                            workers=0,
                        )
                        return CANCELLED_EXIT, decision
                    err(f"burst: {exc}\n")
                    _record_done(
                        mode="local",
                        exit_code=SLOT_WAIT_EXIT,
                        run_started_at=None,
                        workers=0,
                    )
                    return SLOT_WAIT_EXIT, decision

            if decision.place == "local":
                run_started_at = time.time()
                held_units = grant.units if grant is not None else 0
                note = note.model_copy(
                    update={
                        "state": "running",
                        "workers": held_units,
                        "run_started_at": run_started_at,
                        "wait_until": None,
                        "expected_seconds": expected_local_s,
                    }
                )
                update_active_run(local_note_path, note)

                def _local_progress(data: dict[str, Any]) -> None:
                    update_active_run(local_note_path, note.model_copy(update={"progress": data}))
                    _forward_progress(data)

                started = time.monotonic()
                rc = _run_local_tasks(
                    [TaskSpec(cmd=cmd), *(extra_tasks or [])],
                    cwd=cwd,
                    env=e,
                    log_path=persistent_log,
                    run_id=run_id,
                    cache_dir=cache,
                    signals=signals,
                    quiet=quiet,
                    err=err,
                    on_progress=_local_progress,
                    workers=held_units,
                )
                wall = time.monotonic() - started
                if rc == 0:
                    try:
                        record_wall_seconds(
                            cache,
                            history_id,
                            cmd,
                            "local",
                            wall,
                            label=run_label,
                            files_count=files_count,
                        )
                    except OSError as exc:
                        err(f"burst: warning: could not record the duration: {exc}\n")
                _record_done(
                    mode="local",
                    exit_code=rc,
                    run_started_at=run_started_at,
                    workers=held_units,
                )
                return rc, decision
        except Exception as exc:
            error = " ".join(f"{type(exc).__name__}: {exc}".split())
            err(f"burst: local run failed: {error}\n")
            with suppress(Exception):
                _record_done(
                    mode="local",
                    exit_code=REMOTE_FAILED_EXIT,
                    run_started_at=None,
                    workers=0,
                    error=error,
                )
            return REMOTE_FAILED_EXIT, decision
        finally:
            if grant is not None:
                grant.release()
            if decision.place == "local":
                clear_cancel_mark(cache, run_id)
                unregister_active_run(local_note_path)
                signals.restore()

    assert decision.target_name is not None
    target_name = decision.target_name
    assert decision.target_policy is not None
    tpol = decision.target_policy
    backend = backend_loader(tpol.backend)

    cpus = cpus_override or tpol.cpus
    mem = memory_override or tpol.memory_gib
    timeout_s = (timeout_minutes_override or tpol.timeout_minutes) * 60
    task = TaskSpec(
        key="run",
        cmd=cmd,
        cpus=cpus,
        memory_gib=mem,
        timeout_seconds=timeout_s,
        env=dict(extra_env) if extra_env else {},
    )
    all_tasks = [task, *(extra_tasks or [])]
    effective_poll_s = (
        poll_interval_seconds
        if poll_interval_seconds is not None
        else float(getattr(backend, "preferred_poll_seconds", 3.0))
    )

    tmp_run_dir = Path(tempfile.mkdtemp(prefix=f"dop-burst-{run_id}-"))
    bundle_dir = tmp_run_dir / "bundle"
    # Verdict files are read from here only, so nothing an earlier run left can reach them.
    art_dir = persistent_run_dir / "artifacts"
    art_dir.mkdir(parents=True, exist_ok=True)
    if artifacts_out is not None:
        artifacts_out.mkdir(parents=True, exist_ok=True)
    local_log = art_dir / "log.txt"
    persistent_log = local_log

    handle: BurstHandle | None = None
    target_cfg: dict[str, Any] = {
        **tpol.options,
        "target_name": decision.target_name,
        "cwd": str(repo_root),
    }
    ckey = ""
    last_poll: BurstPoll | None = None
    settled = False

    def _charge(
        execution: BurstHandle, seconds: float, exit_code: int, measured: float | None
    ) -> float:
        # A backend names the size it started when that differs from the target's.
        started_cpus = int(execution.meta.get("cpus", cpus))
        started_mem = int(execution.meta.get("memory_gib", mem))
        cost = measured
        if cost is None:
            try:
                cost = backend.estimate_cost_usd(all_tasks, seconds, target_cfg)
            except Exception:
                cost = execution.estimated_cost_usd
        try:
            record_cost(
                cache,
                CostEntry(
                    timestamp=datetime.now(UTC).isoformat(),
                    run_id=execution.run_id,
                    target=target_name,
                    backend=tpol.backend,
                    cost_usd=round(cost, 6),
                    duration_seconds=seconds,
                    cpus=started_cpus,
                    memory_gib=started_mem,
                    exit_code=exit_code,
                ),
            )
            write_exec_meta(
                cost_usd=cost,
                backend=tpol.backend,
                target=target_name,
                run_id=execution.run_id,
                duration_seconds=seconds,
                env=e,
            )
        except OSError as exc:
            err(f"burst: warning: could not book ${cost:.4f}: {exc}\n")
        return cost

    def _settle(
        execution: BurstHandle,
        exit_code: int,
        *,
        seconds: float | None = None,
        error: str = "",
        artifacts: Path | None = None,
    ) -> None:
        """Book the cost and close the record of a started execution, however it ended."""
        nonlocal settled
        if settled:
            return
        settled = True
        if seconds is None:
            # The hardware ran until now, so the limits must see it.
            seconds = round(max(0.0, time.time() - execution.started_at), 3)
        measured = last_poll.measured_cost_usd if last_poll is not None else None
        cost = _charge(execution, seconds, exit_code, measured)
        try:
            _save_remote_record(
                cache,
                execution,
                ckey,
                finished=True,
                exit_code=exit_code,
                artifacts_dir=artifacts,
            )
        except OSError as exc:
            err(f"burst: warning: could not close the remote record: {exc}\n")
        _record_done(
            mode="remote",
            exit_code=exit_code,
            run_started_at=execution.started_at,
            workers=0,
            cost_usd=cost,
            url=execution.url,
            error=error,
        )

    def _abandon(exit_code: int, *, error: str = "") -> threading.Thread | None:
        """End a run without a verdict; a still running execution is cancelled."""
        if handle is None:
            if not settled:
                _record_done(
                    mode="remote",
                    exit_code=exit_code,
                    run_started_at=called_at,
                    workers=0,
                    error=error,
                )
            return None
        sender = None
        if last_poll is None or not last_poll.done:
            sender = send_cancel(backend, handle, target_cfg)
        _settle(handle, exit_code, error=error)
        return sender

    try:
        assert remote_note is not None and remote_note_path is not None
        bundle = create_workspace_bundle(repo_root, bundle_dir)
        # A runner starts in the root of the bundle; the tasks belong where the caller stands
        rel_dir = cwd.resolve().relative_to(repo_root).as_posix()
        rel_dir = "" if rel_dir == "." else rel_dir
        all_tasks = [
            t.model_copy(update={"cmd": in_directory(t.cmd, rel_dir)}) for t in all_tasks
        ]
        raw_prepare = tpol.options.get("prepare_cmd")
        prepare_cmd = (
            [str(p) for p in raw_prepare] if isinstance(raw_prepare, list) and raw_prepare else None
        )
        definition = tpol.options.get("definition")
        runner_files = digest_runner_files(
            repo_root, None if definition is None else str(definition)
        )
        ckey = _content_key(
            bundle.expected_tree, runner_files, rel_dir, tpol, prepare_cmd, all_tasks
        )
        facts.update(tree=bundle.expected_tree, cpus=cpus, memory_gib=mem)

        if not fresh and custom_definition is None and not signals.received:
            reused = _find_finished_record(cache, ckey, decision.target_name)
            if reused is not None:
                prev_handle, prev_code, prev_art_dir = reused
                shutil.copytree(prev_art_dir, art_dir, dirs_exist_ok=True)
                err(
                    f"burst: reused remote run {prev_handle.execution_id} "
                    f"(same workspace & command, exit={prev_code})\n"
                )
                _record_done(
                    mode="remote",
                    exit_code=prev_code,
                    run_started_at=called_at,
                    workers=0,
                    cost_usd=0.0,
                    url=prev_handle.url,
                )
                return prev_code, decision

        if custom_definition is not None:
            target_cfg["custom_definition"] = str(custom_definition.resolve())
            target_cfg["definition_init"] = list(definition_init or [])

        resumed = (
            None
            if custom_definition is not None
            else _find_resumable_handle(cache, ckey, decision.target_name)
        )
        if resumed is not None:
            handle, _ = resumed
            err(f"burst: re-attaching to {handle.execution_id} (same workspace & command)\n")
        else:
            req = BurstJobRequest(
                run_id=run_id,
                title=_run_title(label, cmd_preview, repo_root),
                bundle=bundle,
                tasks=all_tasks,
                prepare_cmd=prepare_cmd,
                target_config=target_cfg,
            )
            remote_note = remote_note.model_copy(update={"phase": "launching"})
            update_active_run(remote_note_path, remote_note)
            if signals.received or read_cancel_mark(cache, run_id) is not None:
                raise Cancelled
            # A signal waits for `start` to name the execution, which is then cancelled.
            handle = backend.start(req)
            _save_remote_record(cache, handle, ckey, finished=False)
            if handle.url:
                err(f"burst: started {handle.execution_id} ({handle.url})\n")

        reserved_path = remote_note_path
        remote_note = remote_note.model_copy(
            update={
                "run_id": handle.run_id,
                "started_at": handle.started_at,
                "run_started_at": handle.started_at,
                "execution_id": handle.execution_id,
                "url": handle.url,
                "phase": "starting",
            }
        )
        remote_note_path = register_active_run(cache, remote_note)
        facts.update(
            cpus=int(handle.meta.get("cpus", cpus)),
            memory_gib=int(handle.meta.get("memory_gib", mem)),
        )
        if handle.run_id != run_id:
            # A re-attached execution keeps the run id its cancel marks are filed under.
            # Its note is written first, so the run never drops out of what is in flight.
            unregister_active_run(reserved_path)

        by_task: dict[str, dict[str, Any]] = {}

        def _remote_progress(tkey: str, data: dict[str, Any]) -> None:
            nonlocal remote_note
            # Parallel tasks report apart, so the last one to print must not hide the others.
            by_task[tkey] = data
            if len(all_tasks) > 1:
                data = {"tasks": dict(by_task)}
            facts["progress"] = data
            assert remote_note is not None
            remote_note = remote_note.model_copy(update={"progress": data})
            assert remote_note_path is not None
            update_active_run(remote_note_path, remote_note)
            _forward_progress(data)

        filters: dict[str, ProgressFilter] = {}
        cursor: dict[str, int] = {}
        exit_seen_at: dict[str, float] = {}
        exit_codes_from_log: dict[str, int] = {}
        open_lines: dict[str, str] = {}
        watchdog_triggered = False
        started_wall = time.monotonic()
        task_timeout = max(t.timeout_seconds for t in all_tasks)
        unreadable_polls = 0
        last_poll_error = ""
        # Why the core gave up on the run; then there is no verdict, whatever it left behind
        abandoned = ""

        def _raise_if_marked() -> None:
            if read_cancel_mark(cache, handle.run_id) is not None:
                raise Cancelled

        with signals.interruptible():
            while True:
                _raise_if_marked()
                try:
                    poll = backend.poll(handle, cursor, target_cfg)
                except Exception as exc:
                    poll = BurstPoll(
                        done=False, poll_error=f"{type(exc).__name__}: {exc}", cursor=cursor
                    )
                last_poll = poll
                cursor = dict(poll.cursor)
                if poll.poll_error:
                    unreadable_polls += 1
                    last_poll_error = poll.poll_error
                else:
                    unreadable_polls = 0

                for tkey, chunk in poll.log_chunks.items():
                    if not chunk:
                        continue
                    if tkey not in filters:
                        filters[tkey] = ProgressFilter(partial(_remote_progress, tkey))
                    shown = filters[tkey].feed(chunk)
                    with local_log.open("a", encoding="utf-8") as lf:
                        lf.write(shown)
                    if remote_note.phase:
                        remote_note = remote_note.model_copy(update={"phase": ""})
                        update_active_run(remote_note_path, remote_note)
                    if not quiet:
                        out(shown)
                    # A chunk may end inside a line; its start waits for the next one.
                    *lines, open_lines[tkey] = (open_lines.get(tkey, "") + chunk).split("\n")
                    for line in lines:
                        parsed_code = parse_exit_line(line, handle.run_id)
                        if parsed_code is not None:
                            exit_codes_from_log[tkey] = parsed_code
                            exit_seen_at.setdefault(tkey, time.monotonic())

                # A backend that rewrites log lines reports the exit line it found itself.
                for tkey, polled in poll.tasks.items():
                    if polled.wrapper_exit_code is not None:
                        exit_codes_from_log[tkey] = polled.wrapper_exit_code
                        exit_seen_at.setdefault(tkey, time.monotonic())

                if poll.done:
                    # `--cancel` can end the execution before its signal arrives here.
                    _raise_if_marked()
                    break

                now_mono = time.monotonic()
                open_tasks = [
                    k
                    for k in handle.meta.get("task_keys", [t.key for t in all_tasks])
                    if (outcome := poll.tasks.get(str(k))) is None or not outcome.done
                ]
                # A backend may report its tasks done only together, so a task that printed its
                # exit line is hung only when no other task is still working.
                if open_tasks and all(
                    str(k) in exit_seen_at
                    and now_mono - exit_seen_at[str(k)] >= watchdog_grace_seconds
                    for k in open_tasks
                ):
                    watchdog_triggered = True
                    err(
                        f"burst: watchdog cancelling {handle.execution_id} "
                        f"(task '{open_tasks[0]}' still open {watchdog_grace_seconds:.0f}s "
                        f"after exit line)\n"
                    )
                    try:
                        backend.cancel(handle, target_cfg)
                    except Exception:
                        pass
                    break

                reserve = handle.meta.get("reserve_seconds", RUN_RESERVE_SECONDS)
                limit = task_timeout + float(reserve)
                if unreadable_polls >= MAX_UNREADABLE_POLLS:
                    abandoned = (
                        f"{unreadable_polls} polls in a row could not read the run: "
                        f"{last_poll_error}"
                    )
                elif time.time() - handle.started_at >= limit:
                    abandoned = f"no result within {limit:.0f}s (task timeout plus reserve)"
                    if last_poll_error:
                        abandoned += f"; last backend error: {last_poll_error}"
                if abandoned:
                    err(f"burst: giving up on {handle.execution_id}: {abandoned}\n")
                    try:
                        backend.cancel(handle, target_cfg)
                    except Exception as exc:
                        err(f"burst: warning: failed to cancel: {exc}\n")
                    break
                time.sleep(effective_poll_s)

            wall_seconds = round(time.monotonic() - started_wall, 3)
            if abandoned:
                # A re-attached run was billed from its start, not from this call's.
                wall_seconds = round(max(0.0, time.time() - handle.started_at), 3)

            try:
                backend.fetch_artifacts(handle, art_dir, target_cfg)
            except Exception as exc:
                err(f"burst: warning: failed to fetch artifacts: {exc}\n")
            for fetched_log in (art_dir / "log.txt", *art_dir.glob("task-*/log.txt")):
                strip_progress_lines(fetched_log)

        task_keys = [str(k) for k in handle.meta.get("task_keys", [t.key for t in all_tasks])]
        task_dirs = [
            art_dir if idx == 0 else (art_dir / f"task-{tkey}")
            for idx, tkey in enumerate(task_keys)
        ]
        # A custom definition builds its own workspace, so there is no tree to compare.
        trees = [] if custom_definition is not None else [_tested_tree(d) for d in task_dirs]
        for remote_tree in trees:
            if remote_tree and remote_tree != bundle.expected_tree:
                _settle(
                    handle,
                    REMOTE_FAILED_EXIT,
                    seconds=wall_seconds,
                    error=f"tree mismatch: runner tested {remote_tree}",
                )
                err(
                    f"burst: tree mismatch! expected {bundle.expected_tree}, "
                    f"runner tested {remote_tree}\n"
                )
                return REMOTE_FAILED_EXIT, decision

        # Append secondary task logs behind `── <key> task ──` and collect per-task verdicts
        per_task_codes: list[int | None] = []
        command_seconds: list[float] = []
        for idx, (tkey, t_dir) in enumerate(zip(task_keys, task_dirs, strict=True)):
            if idx > 0 and (t_dir / "log.txt").is_file():
                sec_log = (t_dir / "log.txt").read_text(encoding="utf-8", errors="replace")
                with local_log.open("a", encoding="utf-8") as lf:
                    lf.write(f"── {tkey} task ──\n{sec_log}")
            t_code: int | None = None
            t_run_json = t_dir / "run.json"
            if t_run_json.is_file():
                try:
                    meta = json.loads(t_run_json.read_text(encoding="utf-8"))
                    if isinstance(meta.get("duration_seconds"), int | float):
                        command_seconds.append(float(meta["duration_seconds"]))
                    if isinstance(meta.get("exit_code"), int):
                        t_code = int(meta["exit_code"])
                except Exception:
                    pass
            if t_code is None and (watchdog_triggered or custom_definition is not None):
                t_code = exit_codes_from_log.get(tkey)
            if t_code is None and len(task_keys) == 1:
                if tkey in exit_codes_from_log:
                    t_code = exit_codes_from_log[tkey]
                elif last_poll is not None:
                    t_out = last_poll.tasks.get(tkey)
                    if t_out is not None and t_out.exit_code is not None:
                        t_code = t_out.exit_code
            per_task_codes.append(t_code)

        if command_seconds:
            # Tasks run side by side; the rest of the wall time is start-up and collection.
            facts["command_seconds"] = max(command_seconds)

        infra_error = ""
        if abandoned:
            infra_error = abandoned
            final_code = REMOTE_FAILED_EXIT
        elif last_poll is not None and last_poll.failed_infrastructure:
            infra_error = last_poll.infra_error or "infrastructure failure without a reason"
            if last_poll.infra_error:
                err(f"burst: infrastructure error: {last_poll.infra_error}\n")
            final_code = REMOTE_FAILED_EXIT
        else:
            final_code = verdict_of(per_task_codes)
            if final_code == REMOTE_FAILED_EXIT:
                outcomes = last_poll.tasks if last_poll is not None else {}
                reasons = []
                for k, task_code in zip(task_keys, per_task_codes, strict=True):
                    if task_code is None or task_code == REMOTE_FAILED_EXIT:
                        outcome = outcomes.get(k)
                        told = outcome.error if outcome is not None else None
                        reasons.append(f"task {k}: {told or 'ended without an exit code'}")
                infra_error = "; ".join(reasons)
                err(f"burst: no verdict: {infra_error}\n")

        unproven = [k for k, tree in zip(task_keys, trees, strict=False) if not tree]
        if unproven and final_code != REMOTE_FAILED_EXIT:
            final_code = REMOTE_FAILED_EXIT
            infra_error = "; ".join(f"task {k}: no tree.txt from the runner" for k in unproven)
            err(f"burst: no verdict: {infra_error}\n")

        _settle(
            handle,
            final_code,
            seconds=wall_seconds,
            error=infra_error,
            artifacts=art_dir,
        )
        if not abandoned:
            with suppress(OSError):
                record_wall_seconds(
                    cache,
                    history_id,
                    cmd,
                    "remote",
                    wall_seconds,
                    label=run_label,
                    files_count=files_count,
                )
        return final_code, decision
    except (Cancelled, Exception) as exc:
        reason = read_cancel_mark(cache, handle.run_id if handle is not None else run_id)
        if isinstance(exc, Cancelled) or signals.received or reason is not None:
            sender = _abandon(CANCELLED_EXIT)
            err(f"burst: cancelled by operator{_cancel_suffix(reason)}\n")
            code = CANCELLED_EXIT
        else:
            error = f"{type(exc).__name__}: {exc}"
            stage = "lost" if handle is not None else "failed to start"
            sender = _abandon(REMOTE_FAILED_EXIT, error=error)
            err(f"burst: remote run {stage} on {decision.target_name}: {error}\n")
            code = REMOTE_FAILED_EXIT
        if sender is not None:
            wait_for_cancel(sender)
        return code, decision
    finally:
        # `KeyboardInterrupt` off the main thread, `SystemExit`: the execution must not stay open.
        if handle is not None and not settled:
            sender = _abandon(REMOTE_FAILED_EXIT, error="burst stopped before the run ended")
            if sender is not None:
                wait_for_cancel(sender)
        if remote_note_path is not None:
            unregister_active_run(remote_note_path)
        shutil.rmtree(bundle_dir, ignore_errors=True)
        shutil.rmtree(tmp_run_dir, ignore_errors=True)
        if artifacts_out is not None:
            try:
                _publish_artifacts(art_dir, artifacts_out)
            except OSError as exc:
                err(f"burst: warning: failed to copy artifacts to {artifacts_out}: {exc}\n")
        signals.restore()
