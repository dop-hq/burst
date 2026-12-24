"""RwxBurstBackend: RWX Cloud BurstBackend plugin for dop-burst."""

from __future__ import annotations

import json
import os
import subprocess
import tarfile
import tempfile
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from dop_burst.plugin import (
    CONTRACT_VERSION,
    PROGRESS_PREFIX,
    RUN_RESERVE_SECONDS,
    SETUP_RESERVE_SECONDS,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    ExternalCostReading,
    TaskOutcome,
    TaskSpec,
    https_clone_url,
)
from dop_burst_rwx.billing import read_rwx_billing
from dop_burst_rwx.definition import (
    COPY_PREFIX,
    build_rwx_remote_line,
    generate_default_ci_yml,
    wrap_custom_definition,
)
from dop_burst_rwx.estimate import BilledTasks, billed_tasks
from dop_burst_rwx.logs import (
    extract_body_lines,
    find_stamped_exit_line,
    parse_rwx_json,
    still_open,
)
from dop_burst_rwx.sizing import (
    RWX_MIN_BILLED_SECONDS,
    estimate_task_cost_usd,
    fit_rwx_cpus,
    rwx_timeout_minutes,
)

# A hung CLI call must not outlast the run's deadline
QUERY_TIMEOUT_SECONDS = 60.0
DOWNLOAD_TIMEOUT_SECONDS = 600.0
# How long `cancel` waits for `rwx cancel`, within the 10 seconds a caller grants a cancel.
CANCEL_WAIT_SECONDS = 8.0


def _rwx_bin(target_config: Mapping[str, Any]) -> str:
    return str(target_config.get("rwx_bin", "rwx"))


def _read_results(
    rwx: str, execution_id: str, task_key: str
) -> tuple[dict[str, Any] | None, str | None]:
    """The `rwx results` answer for one task, or why it tells nothing about the task."""
    try:
        proc = subprocess.run(
            [rwx, "results", execution_id, "--task", task_key, "--json"],
            capture_output=True,
            text=True,
            timeout=QUERY_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return None, f"rwx results timed out after {QUERY_TIMEOUT_SECONDS:g}s"
    parsed = parse_rwx_json(proc.stdout)
    # A failed task may exit non-zero and still report its state.
    if parsed is not None and (
        proc.returncode == 0 or parsed.get("CompletedAt") or parsed.get("Status")
    ):
        return parsed, None
    lines = proc.stderr.strip().splitlines()
    return None, f"rwx results failed ({lines[-1] if lines else f'exit {proc.returncode}'})"


def _init_keys_for(task_key: str) -> tuple[str, str, str]:
    if task_key == "run":
        return "cmd", "cpus", "run-timeout"
    if task_key == "e2e":
        return "e2e-cmd", "e2e-cpus", "e2e-timeout"
    return f"{task_key}-cmd", f"{task_key}-cpus", f"{task_key}-timeout"


def _repo_https_origin(cwd: Path, target_config: Mapping[str, Any]) -> str:
    """The HTTPS URL RWX clones: `options.repository`, else `origin`, without a user part."""
    explicit = target_config.get("repository")
    if isinstance(explicit, str) and explicit.strip():
        source = explicit
    else:
        proc = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            check=False,
        )
        source = proc.stdout if proc.returncode == 0 else ""
    url = https_clone_url(source)
    if url is None:
        # The rejected value stays out of the message: it may hold a token.
        raise RuntimeError(
            f"no usable git origin for RWX to clone from {cwd}: point `origin` at "
            "https://<host>/<owner>/<repo>.git, set `options.repository` on the target, "
            "or add a definition file such as .rwx/ci.yml"
        )
    return url


def _find_tar_file(directory: Path) -> Path | None:
    for item in sorted(directory.rglob("*.tar")):
        if item.is_file():
            return item
    return None


def _definition_tasks(target_config: Mapping[str, Any]) -> list[BilledTasks] | None:
    """The tasks a `--definition` run starts, as its file sizes them; `None` without one."""
    custom = target_config.get("custom_definition")
    if not custom:
        return None
    path = Path(str(custom))
    cwd = target_config.get("cwd")
    pairs = (str(item).partition("=") for item in target_config.get("definition_init", []))
    return billed_tasks(
        path.read_text(encoding="utf-8"),
        init={key: value for key, _, value in pairs},
        rwx_dir=Path(str(cwd)) / ".rwx" if cwd else path.parent,
    )


class RwxBurstBackend:
    """BurstBackend executing tasks on RWX Cloud via the `rwx` CLI."""

    name = "rwx"
    contract_version = CONTRACT_VERSION
    preferred_poll_seconds = 10.0

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        defined = _definition_tasks(target_config)
        if defined is not None:
            billed_s = max(RWX_MIN_BILLED_SECONDS, expected_seconds)
            return round(sum(t.count * t.usd_per_second for t in defined) * billed_s, 6)
        return round(
            sum(estimate_task_cost_usd(t.cpus, expected_seconds, task_key=t.key) for t in tasks),
            6,
        )

    def read_billed_cost(
        self,
        target_config: Mapping[str, Any],
    ) -> ExternalCostReading | None:
        if target_config.get("skip_billing_api") is True:
            return None
        return read_rwx_billing(rwx_bin=_rwx_bin(target_config))

    def start(self, req: BurstJobRequest) -> BurstHandle:
        rwx = _rwx_bin(req.target_config)
        cwd_raw = req.target_config.get("cwd")
        cwd = Path(str(cwd_raw)) if cwd_raw else Path.cwd()
        rwx_dir = cwd / ".rwx"
        rwx_dir_existed = rwx_dir.exists()

        custom_def_raw = req.target_config.get("custom_definition")
        temp_def_path: Path | None = None
        artifacts_expected = True
        task_keys: list[str]
        task_cpus: dict[str, int] = {}
        reserve = RUN_RESERVE_SECONDS
        defined = _definition_tasks(req.target_config)

        try:
            if custom_def_raw:
                artifacts_expected = False
                src_path = Path(str(custom_def_raw))
                limit = max((t.timeout_seconds for t in req.tasks), default=600)
                wrapped_text, task_keys = wrap_custom_definition(
                    src_path.read_text(encoding="utf-8"),
                    limit,
                    rwx_timeout_minutes(limit + SETUP_RESERVE_SECONDS),
                    req.run_id,
                )
                # Tasks of a definition may depend on each other and run one after another.
                reserve = RUN_RESERVE_SECONDS + (len(task_keys) - 1) * (
                    limit + SETUP_RESERVE_SECONDS
                )
                rwx_dir.mkdir(parents=True, exist_ok=True)
                temp_def_path = rwx_dir / (
                    f"{COPY_PREFIX}{os.getpid()}-{uuid.uuid4().hex[:6]}-{src_path.name}"
                )
                temp_def_path.write_text(wrapped_text, encoding="utf-8")
                init_args: list[str] = []
                for item in req.target_config.get("definition_init", []):
                    init_args.extend(["--init", str(item)])
                cli_args = [
                    rwx,
                    "run",
                    str(temp_def_path),
                    *init_args,
                    "--title",
                    req.title,
                    "--json",
                ]
            else:
                def_rel = str(req.target_config.get("definition", ".rwx/ci.yml"))
                def_path = cwd / def_rel
                if not def_path.is_file():
                    repo_url = _repo_https_origin(cwd, req.target_config)
                    rwx_dir.mkdir(parents=True, exist_ok=True)
                    temp_def_path = (
                        rwx_dir / f"{COPY_PREFIX}{os.getpid()}-{uuid.uuid4().hex[:6]}.yml"
                    )
                    base_img = str(req.target_config.get("base_image", "ubuntu:24.04"))
                    temp_def_path.write_text(
                        generate_default_ci_yml(repo_url, base_image=base_img),
                        encoding="utf-8",
                    )
                    def_path = temp_def_path

                task_keys = [t.key for t in req.tasks]
                init_args = []
                target_args: list[str] = []
                for task in req.tasks:
                    cmd_key, cpu_key, to_key = _init_keys_for(task.key)
                    fitted = fit_rwx_cpus(task.cpus, task_key=task.key)
                    task_cpus[task.key] = fitted
                    to_min = rwx_timeout_minutes(task.timeout_seconds + SETUP_RESERVE_SECONDS)
                    init_args.extend(
                        [
                            "--init",
                            f"{cmd_key}={build_rwx_remote_line(task, req.run_id)}",
                            "--init",
                            f"{cpu_key}={fitted}",
                            "--init",
                            f"{to_key}={to_min}m",
                        ]
                    )
                    target_args.extend(["--target", task.key])

                cli_args = [
                    rwx,
                    "run",
                    str(def_path),
                    *init_args,
                    *target_args,
                    "--title",
                    req.title,
                    "--json",
                ]

            proc = subprocess.run(
                cli_args,
                cwd=str(cwd),
                capture_output=True,
                text=True,
                check=False,
                # a signal to the caller's group must not cut off the report of the run's id
                start_new_session=True,
            )
        finally:
            if temp_def_path is not None:
                temp_def_path.unlink(missing_ok=True)
                if not rwx_dir_existed and rwx_dir.is_dir():
                    try:
                        rwx_dir.rmdir()
                    except OSError:
                        pass

        parsed = parse_rwx_json(proc.stdout)
        if not parsed or not parsed.get("RunID"):
            last_err = (
                proc.stderr.strip().splitlines()[-1]
                if proc.stderr.strip()
                else f"exit {proc.returncode}"
            )
            raise RuntimeError(f"rwx run did not start ({last_err})")

        run_id = str(parsed["RunID"])
        run_url = str(parsed["RunURL"]) if parsed.get("RunURL") else None
        size: dict[str, Any] = {}
        if defined is not None:
            size = {
                "cpus": max(t.cpus for t in defined),
                "memory_gib": max(t.memory_gib for t in defined),
                "usd_per_second": sum(t.count * t.usd_per_second for t in defined),
            }
        return BurstHandle(
            run_id=req.run_id,
            backend=self.name,
            target=str(req.target_config.get("target_name", "rwx")),
            execution_id=run_id,
            url=run_url,
            started_at=time.time(),
            estimated_cost_usd=self.estimate_cost_usd(
                req.tasks, RWX_MIN_BILLED_SECONDS, req.target_config
            ),
            meta={
                "task_keys": task_keys,
                "task_cpus": task_cpus,
                "artifacts_expected": artifacts_expected,
                "reserve_seconds": reserve,
                **size,
            },
        )

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        rwx = _rwx_bin(target_config)
        task_keys = [str(k) for k in handle.meta.get("task_keys", ["run"])]
        raw_cpus = handle.meta.get("task_cpus", {})
        task_cpus: dict[str, int] = (
            {str(k): int(v) for k, v in raw_cpus.items()} if isinstance(raw_cpus, dict) else {}
        )

        new_cursor = dict(cursor)
        log_chunks: dict[str, str] = {}
        tasks_out: dict[str, TaskOutcome] = {}
        all_done = True
        poll_error: str | None = None

        for tkey in task_keys:
            res_json, unreadable = _read_results(rwx, handle.execution_id, tkey)
            poll_error = unreadable or poll_error
            open_state = still_open(res_json)
            task_done = open_state is False
            if not task_done:
                all_done = False

            wrapper_exit_code: int | None = None
            wrapper_exit_at: float | None = None

            with tempfile.TemporaryDirectory(prefix="dop-burst-rwx-log-") as tmpdir:
                try:
                    got_log = subprocess.run(
                        [rwx, "logs", handle.execution_id, "--task", tkey, "--output", tmpdir],
                        capture_output=True,
                        text=True,
                        timeout=QUERY_TIMEOUT_SECONDS,
                        check=False,
                    ).returncode == 0
                except subprocess.TimeoutExpired:
                    got_log = False
                log_file = Path(tmpdir) / f"{tkey}.log"
                if got_log and log_file.is_file():
                    raw = log_file.read_text(encoding="utf-8", errors="replace")
                    body = extract_body_lines(raw)
                    seen = new_cursor.get(tkey, 0)
                    if len(body) > seen:
                        fresh = body[seen:]
                        if len(task_keys) > 1:
                            # The runner takes progress lines out by their own prefix.
                            fresh = [
                                line if line.startswith(PROGRESS_PREFIX) else f"{tkey}: {line}"
                                for line in fresh
                            ]
                        log_chunks[tkey] = "\n".join(fresh) + "\n"
                        new_cursor[tkey] = len(body)
                    stamped = find_stamped_exit_line(raw, handle.run_id)
                    if stamped is not None:
                        wrapper_exit_code, wrapper_exit_at = stamped

            tasks_out[tkey] = TaskOutcome(
                key=tkey,
                done=task_done,
                exit_code=wrapper_exit_code if task_done else None,
                wrapper_exit_code=wrapper_exit_code,
                wrapper_exit_at=wrapper_exit_at,
            )

        measured_cost: float | None = None
        if all_done:
            wall = max(1.0, time.time() - handle.started_at)
            if "usd_per_second" in handle.meta:
                billed_s = max(RWX_MIN_BILLED_SECONDS, wall)
                measured_cost = round(float(handle.meta["usd_per_second"]) * billed_s, 6)
            else:
                measured_cost = round(
                    sum(
                        estimate_task_cost_usd(task_cpus.get(tkey, 4), wall, task_key=tkey)
                        for tkey in task_keys
                    ),
                    6,
                )

        return BurstPoll(
            done=all_done,
            poll_error=poll_error,
            tasks=tasks_out,
            log_chunks=log_chunks,
            cursor=new_cursor,
            measured_cost_usd=measured_cost,
        )

    def fetch_artifacts(
        self,
        handle: BurstHandle,
        dest_dir: Path,
        target_config: Mapping[str, Any],
    ) -> None:
        dest_dir.mkdir(parents=True, exist_ok=True)
        if not handle.meta.get("artifacts_expected", True):
            return
        rwx = _rwx_bin(target_config)
        task_keys = [str(k) for k in handle.meta.get("task_keys", ["run"])]

        for idx, tkey in enumerate(task_keys):
            target_dir = dest_dir if idx == 0 else (dest_dir / f"task-{tkey}")
            with tempfile.TemporaryDirectory(prefix="dop-burst-rwx-art-") as tmpdir:
                got = subprocess.run(
                    [
                        rwx,
                        "artifacts",
                        "download",
                        handle.execution_id,
                        "--task",
                        tkey,
                        "--all",
                        "--output",
                        tmpdir,
                    ],
                    capture_output=True,
                    text=True,
                    timeout=DOWNLOAD_TIMEOUT_SECONDS,
                    check=False,
                )
                tar_path = _find_tar_file(Path(tmpdir))
                if got.returncode == 0 and tar_path is not None:
                    if idx == 0:
                        (dest_dir / "log.txt").unlink(missing_ok=True)
                    target_dir.mkdir(parents=True, exist_ok=True)
                    with tarfile.open(tar_path, "r:*") as tar:
                        tar.extractall(path=target_dir, filter="data")

    def cancel(
        self,
        handle: BurstHandle,
        target_config: Mapping[str, Any],
    ) -> None:
        rwx = _rwx_bin(target_config)
        try:
            # In a session of its own the request outlives the caller's group, and a slow
            # one is left running rather than killed.
            proc = subprocess.Popen(
                [rwx, "cancel", handle.execution_id],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            proc.wait(timeout=CANCEL_WAIT_SECONDS)
        except (OSError, subprocess.TimeoutExpired):
            pass


__all__ = ["RwxBurstBackend", "json"]
