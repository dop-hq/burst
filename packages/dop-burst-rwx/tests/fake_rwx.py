"""Realistic fake `rwx` v3.38.1 CLI simulator for hermetic RWX backend & contract tests."""

from __future__ import annotations

import stat
import sys
from pathlib import Path

FAKE_RWX_SCRIPT = r'''#!__PYTHON__
"""Simulated rwx CLI reproducing real RWX v3.38.1 quirks (CI=true, working-tree-only patch,
.rwx/ exclusion, prefixed logs, tar artifacts, billing JSON, cancel)."""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import yaml

STATE_DIR = Path(os.environ["FAKE_RWX_STATE_DIR"])
STATE_DIR.mkdir(parents=True, exist_ok=True)


def _now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _substitute_inits(text: str, inits: dict[str, str]) -> str:
    def repl(m: re.Match[str]) -> str:
        key = m.group(1).strip()
        return inits.get(key, m.group(0))
    return re.sub(r"\$\{\{\s*init\.([a-zA-Z0-9_-]+)\s*\}\}", repl, text)


def _cmd_billing(args: list[str]) -> int:
    billing_file = STATE_DIR / "billing.json"
    if not billing_file.is_file():
        print(json.dumps({"Days": []}))
        return 0
    cfg = json.loads(billing_file.read_text(encoding="utf-8"))
    if cfg.get("fail"):
        print(cfg.get("stderr", "auth expired"), file=sys.stderr)
        return int(cfg.get("exit_code", 1))
    if "raw_stdout" in cfg:
        print(cfg["raw_stdout"])
        return 0
    month = None
    if "--month" in args:
        idx = args.index("--month")
        if idx + 1 < len(args):
            month = args[idx + 1]
    calls_file = STATE_DIR / "billing_calls.jsonl"
    with calls_file.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"month": month, "args": args}) + "\n")
    months_map = cfg.get("months", {})
    key = month or "current"
    days = months_map.get(key, cfg.get("Days", []))
    print(json.dumps({"Days": days}))
    return 0


def _prepare_rwx_checkout(src_repo: Path, dst_work: Path) -> None:
    """Simulate RWX git/clone (committed HEAD) + working-tree-only patch excluding `.rwx/`."""
    dst_work.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "clone", "-q", str(src_repo), str(dst_work)], check=True)
    for item in list(dst_work.iterdir()):
        if item.name in (".git", ".rwx"):
            continue
        if item.is_dir() and not item.is_symlink():
            shutil.rmtree(item)
        else:
            item.unlink(missing_ok=True)
    for item in src_repo.iterdir():
        if item.name in (".git", ".rwx"):
            continue
        target = dst_work / item.name
        if item.is_dir() and not item.is_symlink():
            shutil.copytree(item, target, symlinks=True)
        elif item.is_symlink():
            os.symlink(os.readlink(item), target)
        else:
            shutil.copy2(item, target)


def _cmd_run(args: list[str]) -> int:
    if "--wait" in args:
        print("FAKE_RWX_ERROR: --wait must never be passed to rwx run", file=sys.stderr)
        return 2
    def_file = Path(args[0])
    if def_file.parent.name != ".rwx":
        print(f"FAKE_RWX_ERROR: definition must live under .rwx/, got {def_file}", file=sys.stderr)
        return 2

    inits: dict[str, str] = {}
    targets: list[str] = []
    title = ""
    i = 1
    while i < len(args):
        if args[i] == "--init" and i + 1 < len(args):
            k, _, v = args[i + 1].partition("=")
            inits[k] = v
            i += 2
        elif args[i] == "--target" and i + 1 < len(args):
            targets.append(args[i + 1])
            i += 2
        elif args[i] == "--title" and i + 1 < len(args):
            title = args[i + 1]
            i += 2
        elif args[i] in ("--dir", "--format", "--access-token") and i + 1 < len(args):
            i += 2
        else:
            i += 1

    doc = yaml.safe_load(def_file.read_text(encoding="utf-8"))
    default_inits = (doc.get("on") or {}).get("cli", {}).get("init", {}) or {}
    merged_inits = {str(k): str(v) for k, v in default_inits.items()}
    merged_inits.update(inits)

    tasks_list = [t for t in doc.get("tasks", []) if isinstance(t, dict) and "run" in t]
    if targets:
        selected = [t for t in tasks_list if str(t.get("key")) in targets]
    else:
        selected = tasks_list

    run_id = f"01rwx{uuid.uuid4().hex[:16]}"
    run_dir = STATE_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "title.txt").write_text(title, encoding="utf-8")
    (run_dir / "inits.json").write_text(json.dumps(merged_inits), encoding="utf-8")

    src_repo = Path.cwd()
    drop_art_tasks = set(os.environ.get("FAKE_RWX_DROP_ARTIFACTS", "").split(","))

    for t in selected:
        tkey = str(t["key"])
        script = _substitute_inits(str(t["run"]), merged_inits)
        t_dir = run_dir / f"task-{tkey}"
        work_dir = t_dir / "work"
        art_dir = t_dir / "rwx_artifacts"
        t_dir.mkdir(parents=True, exist_ok=True)
        art_dir.mkdir(parents=True, exist_ok=True)
        _prepare_rwx_checkout(src_repo, work_dir)

        script_path = t_dir / "task.sh"
        script_path.write_text(script, encoding="utf-8")

        driver_path = t_dir / "driver.py"
        driver_code = (
            "import json, os, subprocess, tarfile\n"
            "from datetime import UTC, datetime\n"
            "from pathlib import Path\n"
            f"t_dir = Path({str(t_dir)!r})\n"
            f"work_dir = Path({str(work_dir)!r})\n"
            f"art_dir = Path({str(art_dir)!r})\n"
            'log_file = t_dir / "raw.log"\n'
            'status_file = t_dir / "status.json"\n'
            f"drop_art = {tkey in drop_art_tasks!r}\n"
            "def iso():\n"
            '    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")\n'
            "env = os.environ.copy()\n"
            'env["CI"] = "true"\n'
            'env["RWX_ARTIFACTS"] = str(art_dir)\n'
            'with log_file.open("w", encoding="utf-8", buffering=1) as lf:\n'
            '    lf.write(f"{iso()}\\trwx\\tcontainer setup complete\\n")\n'
            "    proc = subprocess.Popen(\n"
            '        ["bash", "-e", str(t_dir / "task.sh")],\n'
            "        cwd=str(work_dir),\n"
            "        env=env,\n"
            "        stdin=subprocess.DEVNULL,\n"
            "        stdout=subprocess.PIPE,\n"
            "        stderr=subprocess.STDOUT,\n"
            "        start_new_session=True,\n"
            "    )\n"
            '    status_file.write_text(\n'
            '        json.dumps({"pid": proc.pid, "Status": {"Execution": "in_progress"}}),\n'
            '        encoding="utf-8",\n'
            '    )\n'
            "    assert proc.stdout is not None\n"
            '    for raw in iter(proc.stdout.readline, b""):\n'
            '        text = raw.decode("utf-8", errors="replace").rstrip("\\n")\n'
            '        lf.write(f"{iso()}\\tstdout\\t{text}\\n")\n'
            "        lf.flush()\n"
            "    code = proc.wait()\n"
            'if not drop_art and (art_dir / "run").is_dir():\n'
            '    tar_path = t_dir / "run.tar"\n'
            '    with tarfile.open(tar_path, "w") as tar:\n'
            '        for item in sorted((art_dir / "run").rglob("*")):\n'
            "            if item.is_file() or item.is_symlink():\n"
            '                rel = str(item.relative_to(art_dir / "run"))\n'
            '                tar.add(item, arcname=rel, recursive=False)\n'
            "status_file.write_text(\n"
            '    json.dumps({\n'
            '        "pid": proc.pid,\n'
            '        "CompletedAt": iso(),\n'
            '        "Status": {"Execution": "finished"},\n'
            '        "ExitCode": code,\n'
            '    }),\n'
            '    encoding="utf-8",\n'
            ")\n"
        )
        driver_path.write_text(driver_code, encoding="utf-8")
        (t_dir / "status.json").write_text(
            json.dumps({"Status": {"Execution": "in_progress"}}),
            encoding="utf-8",
        )
        subprocess.Popen(
            [sys.executable, str(driver_path)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    print("Warning: uploading local diff patch...")
    print(json.dumps({"RunID": run_id, "RunURL": f"https://cloud.rwx.com/test/runs/{run_id}"}))
    return 0


def _cmd_results(args: list[str]) -> int:
    run_id = args[0]
    tkey = "run"
    if "--task" in args:
        tkey = args[args.index("--task") + 1]
    status_file = STATE_DIR / run_id / f"task-{tkey}" / "status.json"
    if not status_file.is_file():
        print(json.dumps({"Status": {"Execution": "in_progress"}}))
        return 0
    print(status_file.read_text(encoding="utf-8"))
    return 0


def _cmd_logs(args: list[str]) -> int:
    run_id = args[0]
    tkey = args[args.index("--task") + 1]
    out_dir = Path(args[args.index("--output") + 1])
    raw_log = STATE_DIR / run_id / f"task-{tkey}" / "raw.log"
    if not raw_log.is_file():
        return 1
    out_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(raw_log, out_dir / f"{tkey}.log")
    return 0


def _cmd_artifacts(args: list[str]) -> int:
    run_id = args[1]
    tkey = args[args.index("--task") + 1]
    out_dir = Path(args[args.index("--output") + 1])
    tar_src = STATE_DIR / run_id / f"task-{tkey}" / "run.tar"
    if not tar_src.is_file():
        return 1
    sub = out_dir / "nested"
    sub.mkdir(parents=True, exist_ok=True)
    shutil.copy2(tar_src, sub / "run.tar")
    return 0


def _cmd_cancel(args: list[str]) -> int:
    run_id = args[0]
    run_dir = STATE_DIR / run_id
    if not run_dir.is_dir():
        return 0
    for status_file in run_dir.glob("task-*/status.json"):
        data = json.loads(status_file.read_text(encoding="utf-8"))
        pid = data.get("pid")
        if isinstance(pid, int) and pid > 0:
            try:
                os.killpg(pid, signal.SIGTERM)
            except OSError:
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass
            time.sleep(0.1)
            try:
                os.killpg(pid, signal.SIGKILL)
            except OSError:
                pass
        data["CompletedAt"] = _now_iso()
        data["Status"] = {"Execution": "aborted"}
        status_file.write_text(json.dumps(data), encoding="utf-8")
    return 0


def main() -> int:
    args = sys.argv[1:]
    if not args:
        return 2
    sub = args[0]
    if sub == "billing":
        return _cmd_billing(args[1:])
    if sub == "run":
        return _cmd_run(args[1:])
    if sub == "results":
        return _cmd_results(args[1:])
    if sub == "logs":
        return _cmd_logs(args[1:])
    if sub == "artifacts":
        return _cmd_artifacts(args[1:])
    if sub == "cancel":
        return _cmd_cancel(args[1:])
    return 2


if __name__ == "__main__":
    sys.exit(main())
'''


def create_fake_rwx(tmp_path: Path) -> tuple[Path, Path]:
    """Create an executable fake `rwx` binary and its state directory inside `tmp_path`."""
    state_dir = tmp_path / "fake-rwx-state"
    state_dir.mkdir(parents=True, exist_ok=True)
    bin_path = tmp_path / "fake-rwx"
    bin_path.write_text(
        FAKE_RWX_SCRIPT.replace("__PYTHON__", sys.executable),
        encoding="utf-8",
    )
    bin_path.chmod(bin_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bin_path, state_dir
