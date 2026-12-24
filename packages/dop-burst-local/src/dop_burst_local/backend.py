"""IsolatedDirBackend: executes dop-burst jobs in a clean temporary directory via subprocess."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from dop_burst.plugin import (
    CONTRACT_VERSION,
    BurstHandle,
    BurstJobRequest,
    BurstPoll,
    TaskOutcome,
    TaskSpec,
    build_wrapper_script,
)

# Room for the wrapper to end the command, within the 10 seconds a caller grants a cancel.
CANCEL_WAIT_SECONDS = 7.0


class IsolatedDirBackend:
    """Runs bundled tasks in a fresh isolated directory on the local machine."""

    name = "isolated"
    contract_version = CONTRACT_VERSION

    def __init__(self) -> None:
        self._procs: dict[str, subprocess.Popen[bytes]] = {}
        self._dirs: dict[str, Path] = {}

    def estimate_cost_usd(
        self,
        tasks: Sequence[TaskSpec],
        expected_seconds: float,
        target_config: Mapping[str, Any],
    ) -> float:
        return 0.0

    def start(self, req: BurstJobRequest) -> BurstHandle:
        exec_dir = Path(tempfile.mkdtemp(prefix=f"dop-burst-isolated-{req.run_id}-"))
        work_dir = exec_dir / "work"
        art_dir = exec_dir / "artifacts"
        work_dir.mkdir(parents=True, exist_ok=True)
        art_dir.mkdir(parents=True, exist_ok=True)

        wrapper_path = exec_dir / "wrapper_lib.py"
        wrapper_path.write_text(build_wrapper_script(), encoding="utf-8")

        task = req.tasks[0]
        prepare_cmd = req.prepare_cmd or req.target_config.get("prepare_cmd")
        spec = {
            "work_dir": str(work_dir),
            "artifacts_dir": str(art_dir),
            "base_archive": str(req.bundle.base_archive_path)
            if req.bundle.base_archive_path
            else None,
            "overlay_archive": str(req.bundle.overlay_archive_path),
            "deleted_paths": req.bundle.deleted_paths,
            "expected_tree": req.bundle.expected_tree,
            "prepare_cmd": [str(p) for p in prepare_cmd] if isinstance(prepare_cmd, list) else None,
            "cmd": task.cmd,
            "timeout_seconds": task.timeout_seconds,
            "extra_env": task.env,
            "run_id": req.run_id,
        }
        spec_path = exec_dir / "spec.json"
        spec_path.write_text(json.dumps(spec), encoding="utf-8")

        runner_script = exec_dir / "run_isolated.py"
        runner_script.write_text(
            "import json, sys\n"
            "from pathlib import Path\n"
            "import wrapper_lib\n"
            "spec = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))\n"
            "try:\n"
            "    tree = wrapper_lib.unpack_workspace(\n"
            "        Path(spec['work_dir']),\n"
            "        Path(spec['artifacts_dir']),\n"
            "        Path(spec['base_archive']) if spec['base_archive'] else None,\n"
            "        Path(spec['overlay_archive']),\n"
            "        spec['deleted_paths'],\n"
            "        spec['expected_tree'],\n"
            "    )\n"
            "    if spec.get('prepare_cmd'):\n"
            "        wrapper_lib.run_prepare_cmd(\n"
            "            spec['prepare_cmd'],\n"
            "            cwd=Path(spec['work_dir']),\n"
            "            extra_env=dict(spec['extra_env']),\n"
            "        )\n"
            "    meta = wrapper_lib.run_task(\n"
            "        cmd=spec['cmd'],\n"
            "        cwd=Path(spec['work_dir']),\n"
            "        artifacts_dir=Path(spec['artifacts_dir']),\n"
            "        timeout_seconds=int(spec['timeout_seconds']),\n"
            "        extra_env=dict(spec['extra_env']),\n"
            "        tree_hash=tree,\n"
            "        run_id=spec['run_id'],\n"
            "    )\n"
            "except Exception as exc:\n"
            "    # The runner failed, so this is no verdict on the command.\n"
            "    log = Path(spec['artifacts_dir']) / 'log.txt'\n"
            "    log.parent.mkdir(parents=True, exist_ok=True)\n"
            "    with log.open('a', encoding='utf-8') as fh:\n"
            "        fh.write(f'dop-burst isolated error: {exc}\\n')\n"
            "    sys.exit(78)\n"
            "sys.exit(int(meta['exit_code']))\n",
            encoding="utf-8",
        )

        proc = subprocess.Popen(
            [sys.executable, str(runner_script), str(spec_path)],
            cwd=str(exec_dir),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        exec_id = f"isolated-{req.run_id}-{proc.pid}"
        self._procs[exec_id] = proc
        self._dirs[exec_id] = exec_dir

        return BurstHandle(
            run_id=req.run_id,
            backend=self.name,
            target=str(req.target_config.get("target_name", "isolated")),
            execution_id=exec_id,
            url=None,
            started_at=time.time(),
            estimated_cost_usd=0.0,
            meta={"exec_dir": str(exec_dir), "pid": proc.pid},
        )

    def poll(
        self,
        handle: BurstHandle,
        cursor: Mapping[str, int],
        target_config: Mapping[str, Any],
    ) -> BurstPoll:
        exec_dir = self._dirs.get(handle.execution_id) or Path(str(handle.meta["exec_dir"]))
        art_dir = exec_dir / "artifacts"
        log_path = art_dir / "log.txt"

        offset = cursor.get("run", 0)
        chunk = ""
        new_offset = offset
        if log_path.is_file():
            raw = log_path.read_bytes()
            if len(raw) > offset:
                chunk = raw[offset:].decode("utf-8", errors="replace")
                new_offset = len(raw)

        proc = self._procs.get(handle.execution_id)
        done = False
        exit_code: int | None = None
        duration: float | None = None

        if proc is not None:
            # Only `run.json` holds a verdict; how the wrapper itself ended is none.
            done = proc.poll() is not None
        else:
            pid = int(handle.meta.get("pid", 0))
            if pid > 0:
                try:
                    os.kill(pid, 0)
                except OSError:
                    done = True

        run_json = art_dir / "run.json"
        if done and run_json.is_file():
            try:
                meta = json.loads(run_json.read_text(encoding="utf-8"))
                if isinstance(meta.get("exit_code"), int):
                    exit_code = int(meta["exit_code"])
                if isinstance(meta.get("duration_seconds"), int | float):
                    duration = float(meta["duration_seconds"])
            except Exception:
                pass

        return BurstPoll(
            done=done,
            tasks={
                "run": TaskOutcome(
                    key="run",
                    done=done,
                    exit_code=exit_code,
                    duration_seconds=duration,
                )
            },
            log_chunks={"run": chunk} if chunk else {},
            cursor={"run": new_offset},
            measured_cost_usd=0.0 if done else None,
        )

    def fetch_artifacts(
        self,
        handle: BurstHandle,
        dest_dir: Path,
        target_config: Mapping[str, Any],
    ) -> None:
        exec_dir = self._dirs.get(handle.execution_id) or Path(str(handle.meta["exec_dir"]))
        art_dir = exec_dir / "artifacts"
        dest_dir.mkdir(parents=True, exist_ok=True)
        if art_dir.is_dir():
            for item in art_dir.iterdir():
                target = dest_dir / item.name
                if item.is_dir():
                    shutil.copytree(item, target, dirs_exist_ok=True)
                else:
                    shutil.copy2(item, target)

    def cancel(
        self,
        handle: BurstHandle,
        target_config: Mapping[str, Any],
    ) -> None:
        proc = self._procs.get(handle.execution_id)
        pid = proc.pid if proc is not None else int(handle.meta.get("pid", 0))
        if pid <= 0:
            return
        try:
            os.killpg(pid, signal.SIGTERM)
        except OSError:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
        if proc is not None:
            try:
                # the wrapper ends the command before it exits
                proc.wait(timeout=CANCEL_WAIT_SECONDS)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(pid, signal.SIGKILL)
                except OSError:
                    proc.kill()
                proc.wait(timeout=2.0)
