"""Single-command CLI for `dop-burst` (also mounted as `dop burst` via `dop.commands`)."""

from __future__ import annotations

import json
import os
import shlex
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table
from typer.core import TyperCommand

from dop_burst import __version__
from dop_burst.cost import burst_cache_dir, summarize_costs
from dop_burst.plugins import available_backends, load_backend
from dop_burst.policy import (
    BurstMode,
    BurstPolicy,
    PolicyError,
    cycle_next_profile,
    load_burst_policy,
    read_policy_state,
    reset_policy_state,
    resolve_effective_policy,
    resolve_policy_path,
    set_policy_override,
    set_stored_profile,
    unset_policy_override,
)
from dop_burst.progress import progress_text
from dop_burst.protocols import (
    CANCELLED_EXIT,
    REMOTE_FAILED_EXIT,
    SLOT_WAIT_EXIT,
    TIMEOUT_EXIT,
    TaskSpec,
)
from dop_burst.runner import USAGE_EXIT, execute_burst, push_waiting_run, request_cancel
from dop_burst.slots import (
    ActiveRun,
    FinishedRun,
    find_finished_run,
    find_live_run,
    in_flight_cost_usd,
    list_active_runs,
    prune_burst_cache,
    read_finished_runs,
)
from dop_burst.watch import watch_snapshots

app = typer.Typer(
    name="burst",
    help="Run commands across local worker slots and remote cloud backends.",
    add_completion=False,
    no_args_is_help=False,
)

console = Console()
err_console = Console(stderr=True)


def _fmt_time(ts: float | None) -> str:
    if not ts:
        return "—"
    dt = datetime.fromtimestamp(ts)
    today = datetime.now().date()
    return dt.strftime("%H:%M") if dt.date() == today else dt.strftime("%d.%m %H:%M")


def _fmt_min(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    return f"{max(0.0, seconds) / 60.0:.1f}"


def _state_label_for_exit(exit_code: int) -> str:
    if exit_code == 0:
        return "done"
    if exit_code == SLOT_WAIT_EXIT:
        return "no-slot"
    if exit_code == CANCELLED_EXIT:
        return "cancelled"
    if exit_code == TIMEOUT_EXIT:
        return "timeout"
    if exit_code == REMOTE_FAILED_EXIT:
        return "infra-err"
    return "failed"


def _live_run_row(r: ActiveRun, now: float) -> dict[str, Any]:
    waiting = r.state == "waiting"
    elapsed_s = max(0.0, now - (r.started_at if waiting else (r.run_started_at or r.started_at)))
    waited_s = max(0.0, (r.run_started_at - r.started_at)) if r.run_started_at else None
    gives_up = (
        f"{max(0, round((r.wait_until - now) / 60.0))}m"
        if waiting and r.wait_until is not None
        else "—"
    )
    slots_txt = (
        f"→ {r.workers_needed}/{r.budget}"
        if waiting
        else (f"{r.workers}/{r.budget}" if r.mode == "local" else "remote")
    )
    route_txt = r.target or ("local" if r.mode == "local" else (r.backend or "remote"))
    if r.route_reason:
        short = r.route_reason.split(";")[0].strip()
        if len(short) > 28:
            short = short[:27] + "…"
        route_txt = f"{route_txt} ({short})"
    cost_txt = f"~${r.estimated_cost_usd:.3f}" if r.mode == "remote" else "—"
    return {
        "run_id": r.run_id,
        "pid": r.pid,
        "state": r.state,
        "mode": r.mode,
        "label": r.label or (r.cmd[0] if r.cmd else "run"),
        "task_id": r.task_id or "—",
        "branch": r.branch or "—",
        "cwd": r.cwd,
        "start": _fmt_time(r.started_at),
        "ended": "—",
        "min": _fmt_min(elapsed_s),
        "waited": _fmt_min(waited_s),
        "route": route_txt,
        "target": r.target or "",
        "backend": r.backend or "",
        "slots": slots_txt,
        "gives_up": gives_up,
        "cost": cost_txt,
        "cost_usd": r.estimated_cost_usd,
        "exit_code": None,
        "url": r.url or "",
        "log_path": r.log_path or "",
        "cmd": " ".join(r.cmd),
        "phase": r.phase,
        "progress": r.phase or progress_text(r.progress),
        "progress_data": r.progress,
        "expected_seconds": r.expected_seconds,
        "started_at": r.started_at,
        "run_started_at": r.run_started_at,
        "ended_at": None,
        "wait_until": r.wait_until,
        "route_reason": r.route_reason or "",
        "workers": r.workers,
        "workers_needed": r.workers_needed,
        "group": r.group or r.run_id,
        "error": "",
        "commit_run": r.commit_run,
    }


def _finished_run_row(r: FinishedRun) -> dict[str, Any]:
    route_txt = r.target or ("local" if r.mode == "local" else (r.backend or "remote"))
    slots_txt = f"{r.workers}w" if r.mode == "local" else "remote"
    cost_txt = f"${r.cost_usd:.3f}" if r.cost_usd > 0 else "—"
    return {
        "run_id": r.run_id,
        "pid": r.pid,
        "state": _state_label_for_exit(r.exit_code),
        "mode": r.mode,
        "label": r.label or (r.cmd[0] if r.cmd else "run"),
        "task_id": r.task_id or "—",
        "branch": r.branch or "—",
        "cwd": r.cwd,
        "start": _fmt_time(r.started_at),
        "ended": _fmt_time(r.ended_at),
        "min": _fmt_min(r.duration_seconds),
        "waited": _fmt_min(r.waited_seconds),
        "route": route_txt,
        "target": r.target or "",
        "backend": r.backend or "",
        "slots": slots_txt,
        "gives_up": "—",
        "cost": cost_txt,
        "cost_usd": r.cost_usd,
        "exit_code": r.exit_code,
        "url": r.url or "",
        "log_path": r.log_path or "",
        "cmd": " ".join(r.cmd),
        "phase": "",
        "progress": r.error or f"exit {r.exit_code}",
        "progress_data": None,
        "expected_seconds": None,
        "started_at": r.started_at,
        "run_started_at": r.run_started_at,
        "ended_at": r.ended_at,
        "wait_until": None,
        "route_reason": r.route_reason or "",
        "workers": r.workers,
        "workers_needed": 0,
        "group": r.group or r.run_id,
        "error": r.error,
        "commit_run": r.commit_run,
    }


def _status_rows(
    cache_dir: Path, *, include_history: bool = False, history_limit: int = 200
) -> list[dict[str, Any]]:
    now = time.time()
    live = list_active_runs(cache_dir)
    live.sort(key=lambda r: (0 if r.state == "waiting" else 1, r.started_at))
    rows = [_live_run_row(r, now) for r in live]
    if include_history:
        live_ids = {r.run_id for r in live}
        for past in read_finished_runs(cache_dir, limit=history_limit):
            if past.run_id not in live_ids:
                rows.append(_finished_run_row(past))
    return rows


def _print_status(cache_dir: Path, *, as_json: bool, include_history: bool = False) -> None:
    rows = _status_rows(cache_dir, include_history=include_history)
    if as_json:
        sys.stdout.write(json.dumps({"runs": rows}, indent=2) + "\n")
        return
    if not rows:
        console.print("No active burst runs.")
        return
    table = Table(title="Burst Runs" if include_history else "Active Burst Runs")
    table.add_column("Run ID")
    table.add_column("State")
    table.add_column("Label")
    table.add_column("Target")
    table.add_column("PID")
    table.add_column("Slots")
    table.add_column("Min")
    table.add_column("Cost")
    table.add_column("Progress")
    for row in rows:
        table.add_row(
            str(row["run_id"]),
            str(row["state"]),
            str(row["label"]),
            str(row["target"] or "local"),
            str(row["pid"]),
            str(row["slots"]),
            str(row["min"]),
            str(row["cost"]),
            escape(str(row["progress"])),
        )
    console.print(table)


def _read_host_line() -> str:
    parts: list[str] = []
    try:
        load1 = os.getloadavg()[0]
        cpus = os.cpu_count() or 1
        parts.append(f"load {load1:.1f} / {cpus} cores")
    except OSError:
        pass
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        try:
            for line in meminfo.read_text(encoding="utf-8").splitlines():
                if line.startswith("MemAvailable:"):
                    kb = int(line.split()[1])
                    parts.append(f"free RAM {kb / (1024 * 1024):.1f} GiB")
                    break
        except Exception:
            pass
    return " · ".join(parts)


def _print_detail(cache_dir: Path, identifier: str) -> int:
    live = find_live_run(cache_dir, identifier)
    finished = None if live is not None else find_finished_run(cache_dir, identifier)
    if live is None and finished is None:
        sys.stdout.write(f"No burst run matching `{identifier}`.\n")
        return 1

    lines: list[str] = []
    log_path_str: str | None = None
    if live is not None:
        lines.append(f"# {live.label or 'run'} · `{live.run_id}` ({live.state})")
        lines.append("")
        mode_txt = f" (`{live.target}` / `{live.backend}`)" if live.target else ""
        lines.append(f"- **Mode:** `{live.mode}`{mode_txt}")
        lines.append(f"- **PID:** `{live.pid}`")
        lines.append(f"- **Branch:** `{live.branch or '—'}`")
        if live.task_id:
            lines.append(f"- **Task:** `{live.task_id}`")
        lines.append(f"- **Directory:** `{live.cwd}`")
        lines.append(f"- **Started:** `{_fmt_time(live.started_at)}`")
        if live.state == "waiting":
            lines.append(f"- **Workers needed:** `{live.workers_needed}` / `{live.budget}`")
            if live.wait_until:
                rem_min = max(0, round((live.wait_until - time.time()) / 60.0))
                lines.append(f"- **Gives up in:** `{rem_min} min`")
        else:
            lines.append(f"- **Workers held:** `{live.workers}` / `{live.budget}`")
        if live.phase:
            lines.append(f"- **Phase:** {live.phase}")
        if live.route_reason:
            lines.append(f"- **Route:** {live.route_reason}")
        if live.url:
            lines.append(f"- **URL:** {live.url}")
        if live.estimated_cost_usd > 0:
            lines.append(f"- **Estimated cost:** `${live.estimated_cost_usd:.4f}`")
        lines.append(f"- **Command:** `{' '.join(live.cmd)}`")
        host_line = _read_host_line()
        if host_line and live.state == "running" and live.mode == "local":
            lines.append(f"- **Host:** {host_line}")
        log_path_str = live.log_path
    else:
        assert finished is not None
        lines.append(
            f"# {finished.label or 'run'} · `{finished.run_id}` "
            f"({_state_label_for_exit(finished.exit_code)}, exit `{finished.exit_code}`)"
        )
        lines.append("")
        lines.append(
            f"- **Mode:** `{finished.mode}`"
            + (f" (`{finished.target}` / `{finished.backend}`)" if finished.target else "")
        )
        lines.append(f"- **PID:** `{finished.pid}`")
        lines.append(f"- **Branch:** `{finished.branch or '—'}`")
        if finished.task_id:
            lines.append(f"- **Task:** `{finished.task_id}`")
        lines.append(f"- **Directory:** `{finished.cwd}`")
        lines.append(
            f"- **Time:** `{_fmt_time(finished.started_at)}` → `{_fmt_time(finished.ended_at)}` "
            f"(duration `{finished.duration_seconds:.1f}s`, "
            f"waited `{finished.waited_seconds:.1f}s`)"
        )
        if finished.route_reason:
            lines.append(f"- **Route:** {finished.route_reason}")
        if finished.error:
            lines.append(f"- **Error:** {finished.error}")
        if finished.url:
            lines.append(f"- **URL:** {finished.url}")
        if finished.cost_usd > 0:
            lines.append(f"- **Cost:** `${finished.cost_usd:.4f}`")
        lines.append(f"- **Command:** `{' '.join(finished.cmd)}`")
        log_path_str = finished.log_path

    if log_path_str:
        lp = Path(log_path_str)
        lines.append("")
        lines.append(f"## Log (`{lp}`)")
        if lp.is_file():
            tail_lines = lp.read_text(encoding="utf-8", errors="replace").splitlines()[-50:]
            lines.append("")
            lines.append("```text")
            lines.extend(tail_lines)
            lines.append("```")
        else:
            lines.append("\n*(log file not found)*")

    sys.stdout.write("\n".join(lines) + "\n")
    return 0


def _print_cost(policy_path: Path | None, cache_dir: Path, *, as_json: bool) -> None:
    base_policy, resolved = load_burst_policy(policy_path)
    eff = resolve_effective_policy(base_policy, cache_dir)
    policy = eff.policy
    targets_out: dict[str, dict[str, Any]] = {}
    for name, tpol in policy.targets.items():
        flying = in_flight_cost_usd(cache_dir, target=name)
        summary = summarize_costs(cache_dir, target=name, in_flight_usd=flying)
        targets_out[name] = {
            "backend": tpol.backend,
            "spent": summary.model_dump(),
            "limits": tpol.limits.model_dump(),
            "remaining_month_usd": round(
                max(0.0, tpol.limits.month_usd - summary.month_usd - summary.in_flight_usd),
                6,
            ),
        }
    if as_json:
        payload = {
            "policy_path": str(resolved) if resolved else None,
            "profile": eff.profile,
            "targets": targets_out,
        }
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
        return
    table = Table(title="Burst Cost & Limits (USD)")
    table.add_column("Target")
    table.add_column("Backend")
    table.add_column("Today")
    table.add_column("Week")
    table.add_column("Month")
    table.add_column("In Flight")
    for name, info in targets_out.items():
        spent = info["spent"]
        limits = info["limits"]
        table.add_row(
            name,
            str(info["backend"]),
            f"${spent['day_usd']:.4f} / ${limits['day_usd']:.2f}",
            f"${spent['week_usd']:.4f} / ${limits['week_usd']:.2f}",
            f"${spent['month_usd']:.4f} / ${limits['month_usd']:.2f}",
            f"${spent['in_flight_usd']:.4f}",
        )
    console.print(table)


def _targets_cost(pol: BurstPolicy, cache_dir: Path) -> dict[str, dict[str, Any]]:
    targets_cost: dict[str, dict[str, Any]] = {}
    for name, tpol in pol.targets.items():
        flying = in_flight_cost_usd(cache_dir, target=name)
        summary = summarize_costs(cache_dir, target=name, in_flight_usd=flying)
        targets_cost[name] = {
            "backend": tpol.backend,
            "opt_in": tpol.opt_in,
            "cpus": tpol.cpus,
            "memory_gib": tpol.memory_gib,
            "spent": summary.model_dump(),
            "limits": tpol.limits.model_dump(),
        }
    return targets_cost


def _profile_details(base_policy: BurstPolicy, cache_dir: Path) -> dict[str, dict[str, Any]]:
    """What each profile means once it is applied: route modes and the first target's limits."""
    details: dict[str, dict[str, Any]] = {}
    for name in base_policy.profiles:
        pol = resolve_effective_policy(base_policy, cache_dir, profile_override=name).policy
        limits = next((t.limits.model_dump() for t in pol.targets.values()), {})
        details[name] = {
            "routes": {k: v.mode for k, v in pol.routes.items()},
            "limits": limits,
            "under_minutes": pol.under_minutes,
        }
    return details


def _policy_payload(
    policy_path: Path | None, cache_dir: Path, *, profile_override: str | None = None
) -> dict[str, Any]:
    base_policy, resolved = load_burst_policy(policy_path)
    eff = resolve_effective_policy(base_policy, cache_dir, profile_override=profile_override)
    pol = eff.policy
    # Only a state that was read can have chosen the profile
    until = read_policy_state(cache_dir).profile_until if eff.profile_from == "stored" else None
    return {
        "policy_path": str(resolved) if resolved else None,
        "profile": eff.profile,
        "profile_from": eff.profile_from,
        "profile_until": until,
        "broken_reason": eff.broken_reason,
        "env_problems": eff.env_problems,
        "overrides": eff.overrides,
        "override_sources": eff.override_sources,
        "profiles": list(base_policy.profiles.keys()),
        "profile_details": _profile_details(base_policy, cache_dir),
        "default_profile": base_policy.default_profile,
        "under_minutes": pol.under_minutes,
        "local_workers": pol.local_workers,
        "small_least": pol.small_least,
        "small_below": pol.small_below,
        "workers": pol.workers,
        "parts": pol.parts,
        "routes": {k: v.model_dump() for k, v in pol.routes.items()},
        "split": pol.split,
        "targets": _targets_cost(pol, cache_dir),
    }


def _watch_status(policy_path: Path | None, cache_dir: Path, *, include_history: bool) -> None:
    def snapshot() -> str:
        payload: dict[str, Any] = {
            "at": time.time(),
            "runs": _status_rows(cache_dir, include_history=include_history),
            "host": _read_host_line(),
        }
        try:
            payload["policy"] = _policy_payload(policy_path, cache_dir)
        except Exception as exc:
            # A policy file saved half-way must not end the stream.
            payload["policy_error"] = f"{type(exc).__name__}: {exc}"
        return json.dumps(payload, separators=(",", ":"))

    def write(text: str) -> None:
        sys.stdout.write(text)
        sys.stdout.flush()

    watch_snapshots(cache_dir, resolve_policy_path(policy_path), snapshot, write)


def _print_policy_show(
    policy_path: Path | None,
    cache_dir: Path,
    *,
    profile_override: str | None,
    as_json: bool,
) -> None:
    if as_json:
        payload = _policy_payload(policy_path, cache_dir, profile_override=profile_override)
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
        return
    base_policy, resolved = load_burst_policy(policy_path)
    eff = resolve_effective_policy(base_policy, cache_dir, profile_override=profile_override)
    pol = eff.policy
    targets_cost = _targets_cost(pol, cache_dir)

    lines: list[str] = []
    if eff.broken_reason:
        lines.append(f"**Policy warning:** {eff.broken_reason}")
        lines.append("")
    lines.append(f"# Burst Policy (`{eff.profile or 'default'}` · {eff.profile_from})")
    if resolved:
        lines.append(f"- **File:** `{resolved}`")
    lines.append(
        f"- **Local budget:** `{pol.local_workers}` workers · `small_least={pol.small_least}` · "
        f"`under_minutes={pol.under_minutes}`"
    )
    if pol.split:
        split_txt = " : ".join(f"`{name}` {share}" for name, share in pol.split.items())
        lines.append(f"- **Remote split:** {split_txt}")
    if eff.overrides:
        ov_txt = ", ".join(f"`{k}={v}`" for k, v in sorted(eff.overrides.items()))
        lines.append(f"- **Overrides:** {ov_txt}")
    if base_policy.profiles:
        lines.append("")
        lines.append("## Profiles")
        lines.append("")
        names = list(base_policy.profiles.keys())
        header_cells = " | ".join(f"**{n}**" if n == eff.profile else n for n in names)
        lines.append(f"| Key | {header_cells} |")
        lines.append("| --- | " + " | ".join("---" for _ in names) + " |")
        for rname in sorted(pol.routes.keys()):
            cells: list[str] = []
            for n in names:
                peff = resolve_effective_policy(base_policy, cache_dir, profile_override=n).policy
                rt = peff.routes.get(rname)
                cells.append(rt.mode if rt else "—")
            lines.append(f"| route `{rname}` | " + " | ".join(cells) + " |")
        under_cells = [
            str(
                resolve_effective_policy(
                    base_policy, cache_dir, profile_override=n
                ).policy.under_minutes
            )
            for n in names
        ]
        lines.append("| `under_minutes` | " + " | ".join(under_cells) + " |")
        worker_cells = [
            str(
                resolve_effective_policy(
                    base_policy, cache_dir, profile_override=n
                ).policy.local_workers
            )
            for n in names
        ]
        lines.append("| `local_workers` | " + " | ".join(worker_cells) + " |")
    lines.append("")
    lines.append("## Targets & Spend (USD)")
    lines.append("")
    lines.append("| Target | Backend | Size | Today | Week | Month | In Flight |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- |")
    for name, info in targets_cost.items():
        spent = info["spent"]
        limits = info["limits"]
        opt = " (opt-in)" if info["opt_in"] else ""
        lines.append(
            f"| `{name}`{opt} | `{info['backend']}` | {info['cpus']}c / {info['memory_gib']}G "
            f"| ${spent['day_usd']:.2f} / ${limits['day_usd']:.2f} "
            f"| ${spent['week_usd']:.2f} / ${limits['week_usd']:.2f} "
            f"| ${spent['month_usd']:.2f} / ${limits['month_usd']:.2f} "
            f"| ${spent['in_flight_usd']:.2f} |"
        )
    sys.stdout.write("\n".join(lines) + "\n")


def _run_cancel(
    cancel_id: str | None,
    cancel_branch: str | None,
    reason: str,
    policy_path: Path | None,
    cache_dir: Path,
) -> int:
    base_policy, _ = load_burst_policy(policy_path)
    cancelled = request_cancel(
        cache_dir,
        identifier=cancel_id,
        branch=cancel_branch,
        reason=reason,
        policy=base_policy,
    )
    if not cancelled:
        target = cancel_id or f"branch:{cancel_branch}"
        err_console.print(f"burst: no active run matching '{target}'")
        return 1
    for rid in cancelled:
        console.print(f"Cancelled {rid}")
    return 0


_TARGET_HINT = """
It needs a target to act on. Add one to ~/.config/dop/policy.yaml, then run it again:

burst:
  targets:
    gcp-ultra:
      backend: gcp
      allowed_origins: [github.com/<owner>/<repo>]
      options:
        project: <gcp-project>"""


def _run_backend_action(
    action: str,
    target_name: str | None,
    policy_path: Path | None,
    dockerfile: Path | None,
) -> int:
    policy, path = load_burst_policy(policy_path)
    flag = f"--{action.replace('_', '-')}"
    tname = target_name or next(iter(policy.targets), None)
    if tname is None or tname not in policy.targets:
        if path is None or not path.is_file():
            where = f" at {path}" if path is not None else ""
            problem = f"no policy file{where}"
        elif not policy.targets:
            problem = f"no targets in {path}"
        else:
            known = ", ".join(policy.targets)
            problem = f"unknown target '{tname}' in {path} (targets: {known})"
        hint = "" if policy.targets else _TARGET_HINT
        # Plain text: the console would wrap the path and read `[...]` as markup.
        sys.stderr.write(f"burst: {flag}: {problem}{hint}\n")
        return 2
    tpol = policy.targets[tname]
    backend = load_backend(tpol.backend)
    fn = getattr(backend, action, None)
    if not callable(fn):
        err_console.print(
            f"burst: backend '{tpol.backend}' does not support {flag}"
        )
        return 2
    if action == "sync_image":
        fn(tpol.options, dockerfile=dockerfile, context_dir=Path.cwd())
    else:
        fn(tpol.options)
    return 0


def _parse_extra_task(spec: str, default_timeout_s: int) -> TaskSpec:
    """Parse `--extra-task key:cpus:cmd` (e.g. `e2e:8:pnpm e2e`) into a TaskSpec."""
    parts = spec.split(":", 2)
    if len(parts) != 3 or not parts[0].strip() or not parts[1].strip().isdigit():
        raise typer.BadParameter(
            f"--extra-task expects 'key:cpus:cmd' (e.g. 'e2e:8:pnpm e2e'), got '{spec}'"
        )
    try:
        parsed_cmd = shlex.split(parts[2])
    except ValueError as exc:
        raise typer.BadParameter(f"--extra-task command is unreadable ({exc}): '{spec}'") from None
    if not parsed_cmd:
        raise typer.BadParameter(f"--extra-task command is empty in '{spec}'")
    return TaskSpec(
        key=parts[0].strip(),
        cpus=int(parts[1].strip()),
        cmd=parsed_cmd,
        timeout_seconds=default_timeout_s,
    )


def _parse_env_pairs(items: list[str] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items or []:
        if "=" not in item:
            raise typer.BadParameter(f"--env expects KEY=VAL, got '{item}'")
        k, v = item.split("=", 1)
        if not k.strip():
            raise typer.BadParameter(f"--env key is empty in '{item}'")
        out[k.strip()] = v
    return out


class _BurstCommand(TyperCommand):
    """Ends a failure of burst itself with a code that no gate reads as red tests."""

    def invoke(self, ctx: Any) -> Any:
        try:
            return super().invoke(ctx)
        except PolicyError as exc:
            sys.stderr.write(f"burst: {exc}\n")
            raise typer.Exit(USAGE_EXIT) from None
        except (typer.Exit, typer.Abort, typer.BadParameter, BrokenPipeError):
            raise
        except Exception as exc:
            error = " ".join(f"{type(exc).__name__}: {exc}".split())
            sys.stderr.write(f"burst: error: {error}\n")
            raise typer.Exit(REMOTE_FAILED_EXIT) from None


@app.command(
    cls=_BurstCommand,
    context_settings={"allow_interspersed_args": False},
)
def burst(
    cmd: Annotated[
        list[str] | None,
        typer.Argument(help="Command to execute (put `--` before command flags)"),
    ] = None,
    when_busy: Annotated[
        bool, typer.Option("--when-busy", help="Burst remotely only when local workers are busy")
    ] = False,
    always: Annotated[
        bool, typer.Option("--always", help="Always burst remotely (subject to cost limits)")
    ] = False,
    local: Annotated[bool, typer.Option("--local", help="Force local execution")] = False,
    target: Annotated[
        str | None, typer.Option("--target", help="Explicit burst target name from policy.yaml")
    ] = None,
    route: Annotated[
        str | None, typer.Option("--route", help="Named route from policy.yaml")
    ] = None,
    profile: Annotated[
        str | None, typer.Option("--profile", help="Burst profile name for this call")
    ] = None,
    cpus: Annotated[
        int | None, typer.Option("--cpus", min=1, help="Override remote vCPU count")
    ] = None,
    memory_gib: Annotated[
        int | None, typer.Option("--memory-gib", min=1, help="Override remote memory in GiB")
    ] = None,
    timeout_min: Annotated[
        int | None, typer.Option("--timeout-min", min=1, help="Override task timeout in minutes")
    ] = None,
    workers: Annotated[int, typer.Option("--workers", min=1, help="Local worker slots needed")] = 1,
    min_workers: Annotated[
        int | None,
        typer.Option("--min-workers", min=1, help="Minimum local worker slots for small runs"),
    ] = None,
    wait_timeout_min: Annotated[
        int,
        typer.Option("--wait-timeout-min", min=1, help="Max minutes to wait for local slots"),
    ] = 60,
    ignore_slots: Annotated[
        bool,
        typer.Option("--ignore-slots", help="Run immediately without taking local worker slots"),
    ] = False,
    files_count: Annotated[
        int | None,
        typer.Option("--files-count", min=0, help="File count for scaled duration expectation"),
    ] = None,
    label: Annotated[
        str | None, typer.Option("--label", help="Short run label (e.g. verify, related)")
    ] = None,
    task_id: Annotated[
        str | None, typer.Option("--task-id", help="Task or unit ID associated with this run")
    ] = None,
    commit_run: Annotated[
        bool, typer.Option("--commit-run", help="Mark run note as a detached commit run")
    ] = False,
    fresh: Annotated[
        bool, typer.Option("--fresh", help="Skip finished remote content-key reuse")
    ] = False,
    env_var: Annotated[
        list[str] | None,
        typer.Option("--env", help="Environment variable KEY=VAL for the command (repeatable)"),
    ] = None,
    artifacts_out: Annotated[
        Path | None, typer.Option("--artifacts-out", help="Directory to save downloaded artifacts")
    ] = None,
    extra_task: Annotated[
        list[str] | None,
        typer.Option("--extra-task", help="Parallel task spec 'key:cpus:cmd' (repeatable)"),
    ] = None,
    definition: Annotated[
        Path | None,
        typer.Option("--definition", help="Custom RWX definition YAML to wrap and run"),
    ] = None,
    init: Annotated[
        list[str] | None,
        typer.Option("--init", help="Init parameter k=v for --definition (repeatable)"),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Show route decision and cost estimate without running"),
    ] = False,
    policy: Annotated[Path | None, typer.Option("--policy", help="Path to policy.yaml")] = None,
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help="Do not echo live stdout")] = False,
    as_json: Annotated[
        bool, typer.Option("--json", help="Print machine-readable JSON output")
    ] = False,
    setup: Annotated[
        bool, typer.Option("--setup", help="Bootstrap cloud resources for the configured target")
    ] = False,
    sync_image: Annotated[
        bool, typer.Option("--sync-image", help="Build and push the runner base image")
    ] = False,
    dockerfile: Annotated[
        Path | None, typer.Option("--dockerfile", help="Custom Dockerfile for --sync-image")
    ] = None,
    status: Annotated[
        bool, typer.Option("--status", help="Show active local and remote burst runs")
    ] = False,
    history: Annotated[
        bool, typer.Option("--history", help="Include finished runs in --status output")
    ] = False,
    watch: Annotated[
        bool,
        typer.Option("--watch", help="With --status: stream one JSON snapshot line per change"),
    ] = False,
    detail: Annotated[
        str | None, typer.Option("--detail", help="Show Markdown details for a run ID or PID")
    ] = None,
    remote: Annotated[
        str | None,
        typer.Option("--remote", help="Push a waiting local run to a remote backend"),
    ] = None,
    force: Annotated[
        bool, typer.Option("--force", help="Force --remote past route, threshold, and cost guards")
    ] = False,
    cost: Annotated[
        bool, typer.Option("--cost", help="Show day/week/month spend against policy limits")
    ] = False,
    cancel: Annotated[
        str | None,
        typer.Option("--cancel", help="Cancel a live run by run ID, execution ID, or PID"),
    ] = None,
    cancel_branch: Annotated[
        str | None,
        typer.Option("--cancel-branch", help="Cancel every live run on the given git branch"),
    ] = None,
    reason: Annotated[
        str, typer.Option("--reason", help="Operator reason recorded on --cancel")
    ] = "",
    policy_show: Annotated[
        bool, typer.Option("--policy-show", help="Show active burst profile, overrides, and spend")
    ] = False,
    set_profile: Annotated[
        str | None, typer.Option("--set-profile", help="Persist the active burst profile")
    ] = None,
    for_minutes: Annotated[
        int | None,
        typer.Option("--for", min=1, help="With --set-profile: minutes until the default returns"),
    ] = None,
    next_profile: Annotated[
        bool, typer.Option("--next-profile", help="Cycle to the next burst profile in policy.yaml")
    ] = False,
    set_override: Annotated[
        str | None,
        typer.Option("--set-override", help="Persist a policy override KEY=VAL over all profiles"),
    ] = None,
    unset_override: Annotated[
        str | None, typer.Option("--unset-override", help="Remove a persisted policy override KEY")
    ] = None,
    reset_policy: Annotated[
        bool, typer.Option("--reset-policy", help="Clear stored profile choice and all overrides")
    ] = False,
    prune: Annotated[
        bool, typer.Option("--prune", help="Prune old cached run logs and remote records")
    ] = False,
    days: Annotated[
        int, typer.Option("--days", min=1, help="Retention age in days for --prune")
    ] = 14,
    version: Annotated[
        bool, typer.Option("--version", "-V", help="Print version and installed backends")
    ] = False,
) -> None:
    """Execute a command locally or burst it to a configured remote backend."""
    if version:
        backends = ", ".join(available_backends()) or "none"
        console.print(f"dop-burst {__version__} (backends: {backends})")
        raise typer.Exit(0)

    cache_dir = burst_cache_dir()

    if status:
        if watch:
            _watch_status(policy, cache_dir, include_history=history)
            raise typer.Exit(0)
        _print_status(cache_dir, as_json=as_json, include_history=history)
        raise typer.Exit(0)

    if detail is not None:
        raise typer.Exit(_print_detail(cache_dir, detail))

    if cost:
        _print_cost(policy, cache_dir, as_json=as_json)
        raise typer.Exit(0)

    if policy_show:
        _print_policy_show(policy, cache_dir, profile_override=profile, as_json=as_json)
        raise typer.Exit(0)

    if set_profile is not None:
        base_policy, _ = load_burst_policy(policy)
        try:
            set_stored_profile(cache_dir, base_policy, set_profile, minutes=for_minutes)
        except ValueError as exc:
            err_console.print(f"burst: {exc}")
            raise typer.Exit(2) from None
        span = f" for {for_minutes} min" if for_minutes is not None else ""
        console.print(f"Burst profile set to '{set_profile}'{span}.")
        raise typer.Exit(0)

    if next_profile:
        base_policy, _ = load_burst_policy(policy)
        try:
            nxt = cycle_next_profile(cache_dir, base_policy)
        except ValueError as exc:
            err_console.print(f"burst: {exc}")
            raise typer.Exit(2) from None
        console.print(f"Burst profile switched to '{nxt}'.")
        _print_policy_show(policy, cache_dir, profile_override=None, as_json=False)
        raise typer.Exit(0)

    if set_override is not None:
        if "=" not in set_override:
            err_console.print("burst: --set-override expects KEY=VAL")
            raise typer.Exit(2)
        ok, ov = set_override.split("=", 1)
        try:
            set_policy_override(cache_dir, ok, ov)
        except ValueError as exc:
            err_console.print(f"burst: {exc}")
            raise typer.Exit(2) from None
        console.print(f"Stored burst override {ok}={ov}.")
        raise typer.Exit(0)

    if unset_override is not None:
        try:
            unset_policy_override(cache_dir, unset_override)
        except ValueError as exc:
            err_console.print(f"burst: {exc}")
            raise typer.Exit(2) from None
        console.print(f"Removed burst override '{unset_override}'.")
        raise typer.Exit(0)

    if reset_policy:
        reset_policy_state(cache_dir)
        console.print("Cleared stored burst profile and all overrides.")
        raise typer.Exit(0)

    if remote is not None:
        ok_push, msg = push_waiting_run(cache_dir, remote, force=force)
        if ok_push:
            console.print(msg)
            raise typer.Exit(0)
        err_console.print(f"burst: {msg}")
        raise typer.Exit(1)

    if cancel is not None or cancel_branch is not None:
        raise typer.Exit(_run_cancel(cancel, cancel_branch, reason, policy, cache_dir))

    if prune:
        report = prune_burst_cache(cache_dir, days=days, dry_run=dry_run)
        if as_json:
            sys.stdout.write(json.dumps(report, indent=2) + "\n")
        else:
            verb = "Would remove" if dry_run else "Removed"
            mb = report["freed_bytes"] / (1024 * 1024)
            console.print(
                f"{verb} {report['removed_count']} entries older than {days} days ({mb:.2f} MiB)."
            )
        raise typer.Exit(0)

    if setup:
        raise typer.Exit(_run_backend_action("setup", target, policy, None))

    if sync_image:
        raise typer.Exit(_run_backend_action("sync_image", target, policy, dockerfile))

    if not cmd and definition is None:
        err_console.print(
            "burst: missing command (usage: dop-burst [OPTIONS] -- <cmd...> or --help)"
        )
        raise typer.Exit(2)

    modes = [
        m for m, flag in (("when-busy", when_busy), ("always", always), ("never", local)) if flag
    ]
    if len(modes) > 1:
        err_console.print("burst: pass at most one of --when-busy, --always, --local")
        raise typer.Exit(2)
    mode_override: BurstMode | None = modes[0] if modes else None  # type: ignore[assignment]
    if definition is not None and mode_override is None:
        mode_override = "always"

    base_policy, _ = load_burst_policy(policy)
    eff = resolve_effective_policy(base_policy, cache_dir, profile_override=profile)
    for prob in eff.env_problems:
        err_console.print(f"burst: policy warning: {prob}")

    parsed_extra = (
        [_parse_extra_task(s, (timeout_min or 30) * 60) for s in extra_task] if extra_task else None
    )
    parsed_env = _parse_env_pairs(env_var)
    effective_cmd = cmd if cmd else ["rwx", str(definition)]
    exit_code, decision = execute_burst(
        cmd=effective_cmd,
        cwd=Path.cwd(),
        policy=eff.policy,
        extra_tasks=parsed_extra,
        custom_definition=definition,
        definition_init=init,
        mode_override=mode_override,
        target_override=target,
        route_name=route,
        cpus_override=cpus,
        memory_override=memory_gib,
        timeout_minutes_override=timeout_min,
        workers_needed=workers,
        min_workers=min_workers,
        wait_timeout_seconds=float(wait_timeout_min * 60),
        ignore_slots=ignore_slots,
        files_count=files_count,
        label=label,
        task_id=task_id,
        commit_run=commit_run,
        fresh=fresh or os.environ.get("DOP_BURST_FRESH") == "1",
        extra_env=parsed_env or None,
        broken_reason=eff.broken_reason,
        artifacts_out=artifacts_out,
        dry_run=dry_run,
        quiet=quiet,
        cache_dir=cache_dir,
    )
    if dry_run and as_json and exit_code == 0:
        payload = {
            "place": decision.place,
            "reason": decision.reason,
            "target": decision.target_name,
            "backend": decision.backend_name,
            "estimated_cost_usd": decision.estimated_cost_usd,
            "profile": eff.profile,
        }
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
    raise typer.Exit(exit_code)


def main() -> None:
    app()
