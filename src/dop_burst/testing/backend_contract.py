"""Reusable contract test checks every BurstBackend plugin must pass."""

from __future__ import annotations

import os
import signal
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from contextlib import suppress
from pathlib import Path
from typing import Any

from dop_burst.bundle import create_workspace_bundle
from dop_burst.plugins import check_contract
from dop_burst.protocols import BurstBackend, BurstJobRequest, TaskSpec
from dop_burst.wrapper import parse_exit_line


def _init_sample_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=str(repo_dir), check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=str(repo_dir), check=True)
    subprocess.run(["git", "config", "user.email", "test@local"], cwd=str(repo_dir), check=True)
    (repo_dir / "keep.txt").write_text("original\n", encoding="utf-8")
    (repo_dir / "delete_me.txt").write_text("bye\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=str(repo_dir), check=True)
    subprocess.run(["git", "commit", "-q", "-m", "initial"], cwd=str(repo_dir), check=True)


def _run_to_completion(
    backend: BurstBackend,
    req: BurstJobRequest,
    target_config: Mapping[str, Any],
    *,
    timeout_s: float = 20.0,
) -> tuple[int, str, Path]:
    handle = backend.start(req)
    cursor: dict[str, int] = {}
    logs: list[str] = []
    deadline = time.monotonic() + timeout_s
    final_poll = None
    while time.monotonic() < deadline:
        poll = backend.poll(handle, cursor, target_config)
        final_poll = poll
        cursor = dict(poll.cursor)
        for chunk in poll.log_chunks.values():
            logs.append(chunk)
        if poll.done:
            break
        time.sleep(0.1)
    assert final_poll is not None and final_poll.done, "backend did not finish in time"
    art_dir = req.bundle.overlay_archive_path.parent / "fetched-artifacts"
    backend.fetch_artifacts(handle, art_dir, target_config)
    outcome = final_poll.tasks["run"]
    assert outcome.exit_code is not None
    return outcome.exit_code, "".join(logs), art_dir


def check_contract_version(
    backend: BurstBackend,
    _target_config: Mapping[str, Any],
    _tmp_path: Path,
) -> None:
    declared = check_contract(backend.name, backend)
    assert declared


def check_green_and_red_exit_codes(
    backend: BurstBackend,
    target_config: Mapping[str, Any],
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo-exit"
    _init_sample_repo(repo)

    b0 = create_workspace_bundle(repo, tmp_path / "b0")
    req0 = BurstJobRequest(
        run_id="contract-green",
        title="green",
        bundle=b0,
        tasks=[TaskSpec(cmd=[sys.executable, "-c", "print('hello-green')"])],
        target_config=dict(target_config),
    )
    code0, log0, _ = _run_to_completion(backend, req0, target_config)
    assert code0 == 0
    assert "hello-green" in log0
    exit_lines = [parse_exit_line(line, req0.run_id) for line in log0.splitlines()]
    assert 0 in exit_lines, "no exit line marked with the run id"

    b1 = create_workspace_bundle(repo, tmp_path / "b1")
    req1 = BurstJobRequest(
        run_id="contract-red",
        title="red",
        bundle=b1,
        tasks=[TaskSpec(cmd=[sys.executable, "-c", "import sys; sys.exit(3)"])],
        target_config=dict(target_config),
    )
    code1, _, _ = _run_to_completion(backend, req1, target_config)
    assert code1 == 3


def check_workspace_fidelity(
    backend: BurstBackend,
    target_config: Mapping[str, Any],
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo-fidelity"
    _init_sample_repo(repo)
    # Tracked edit, tracked delete, untracked file, executable script
    (repo / "keep.txt").write_text("edited\n", encoding="utf-8")
    (repo / "delete_me.txt").unlink()
    (repo / "untracked.txt").write_text("brand new\n", encoding="utf-8")
    script = repo / "run.sh"
    script.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

    bundle = create_workspace_bundle(repo, tmp_path / "b-fid")
    check_py = (
        "import os, pathlib; "
        "assert pathlib.Path('keep.txt').read_text() == 'edited\\n'; "
        "assert not pathlib.Path('delete_me.txt').exists(); "
        "assert pathlib.Path('untracked.txt').read_text() == 'brand new\\n'; "
        "assert os.access('run.sh', os.X_OK); "
        "print('fidelity-ok')"
    )
    req = BurstJobRequest(
        run_id="contract-fidelity",
        title="fidelity",
        bundle=bundle,
        tasks=[TaskSpec(cmd=[sys.executable, "-c", check_py])],
        target_config=dict(target_config),
    )
    code, log, art_dir = _run_to_completion(backend, req, target_config)
    assert code == 0, log
    assert "fidelity-ok" in log
    assert (art_dir / "tree.txt").read_text(encoding="utf-8").strip() == bundle.expected_tree


def _is_running(pid: int) -> bool:
    try:
        stat_line = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return False
    return stat_line.rsplit(")", 1)[1].split()[0] != "Z"


def _end_survivors(pids: list[int], *, grace_s: float = 2.0) -> list[int]:
    """Return the processes still running after `grace_s`, and kill them."""
    deadline = time.monotonic() + grace_s
    while any(map(_is_running, pids)) and time.monotonic() < deadline:
        time.sleep(0.05)
    left = [pid for pid in pids if _is_running(pid)]
    for pid in left:
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
    return left


def check_orphan_process_cleanup(
    backend: BurstBackend,
    target_config: Mapping[str, Any],
    tmp_path: Path,
) -> None:
    """No process the command leaves behind runs on after the task.

    The command notes the ids of its processes under `tmp_path`, so the runner under test must
    share the test host's filesystem and process table.
    """
    repo = tmp_path / "repo-orphan"
    _init_sample_repo(repo)
    bundle = create_workspace_bundle(repo, tmp_path / "b-orphan")
    pid_file = tmp_path / "orphan-pids.txt"
    # Two detached children: one holds stdout open, the other ignores SIGTERM
    spawn_orphans = (
        "import pathlib, subprocess, sys\n"
        "def orphan(code, **kwargs):\n"
        "    args = [sys.executable, '-c', code]\n"
        "    return subprocess.Popen(args, start_new_session=True, **kwargs)\n"
        "holder = orphan('import time; time.sleep(120)')\n"
        "deaf = orphan(\n"
        "    'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); '\n"
        "    'print(flush=True); time.sleep(120)',\n"
        "    stdout=subprocess.PIPE,\n"
        ")\n"
        "deaf.stdout.readline()\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(f'{{holder.pid}} {{deaf.pid}}')\n"
        "print('parent-done')\n"
    )
    req = BurstJobRequest(
        run_id="contract-orphan",
        title="orphan",
        bundle=bundle,
        tasks=[TaskSpec(cmd=[sys.executable, "-c", spawn_orphans])],
        target_config=dict(target_config),
    )
    pids: list[int] = []
    t0 = time.monotonic()
    try:
        code, log, _ = _run_to_completion(backend, req, target_config, timeout_s=15.0)
        elapsed = time.monotonic() - t0
    finally:
        # Counted even when the task never ends, which is what a held stdout leads to
        if pid_file.is_file():
            pids = [int(pid) for pid in pid_file.read_text(encoding="utf-8").split()]
        left = _end_survivors(pids)
        assert not left, f"{len(left)} of {len(pids)} processes of the command are still running"
    assert code == 0, log
    assert len(pids) == 2, "the command did not start its processes"
    assert elapsed < 12.0, f"orphan held task open for {elapsed:.1f}s"
    assert f"{len(pids)} processes left" in log


def check_artifacts_roundtrip(
    backend: BurstBackend,
    target_config: Mapping[str, Any],
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo-art"
    _init_sample_repo(repo)
    bundle = create_workspace_bundle(repo, tmp_path / "b-art")
    write_art = (
        "import os, pathlib; "
        "pathlib.Path(os.environ['DOP_BURST_ARTIFACTS'], 'custom.json').write_text('{\"ok\":true}')"
    )
    req = BurstJobRequest(
        run_id="contract-art",
        title="art",
        bundle=bundle,
        tasks=[TaskSpec(cmd=[sys.executable, "-c", write_art])],
        target_config=dict(target_config),
    )
    code, _, art_dir = _run_to_completion(backend, req, target_config)
    assert code == 0
    assert (art_dir / "custom.json").read_text(encoding="utf-8") == '{"ok":true}'


def check_cancel(
    backend: BurstBackend,
    target_config: Mapping[str, Any],
    tmp_path: Path,
) -> None:
    """`cancel` ends the command: it writes no more, even when it ignores `SIGTERM`.

    The command writes to a file under `tmp_path`, so the runner under test must share the
    test host's filesystem (a local runner, or a fake of a cloud one).
    """
    repo = tmp_path / "repo-cancel"
    _init_sample_repo(repo)
    bundle = create_workspace_bundle(repo, tmp_path / "b-cancel")
    beat = tmp_path / "cancel-beat.txt"
    write_forever = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "end = time.monotonic() + 60\n"
        "while time.monotonic() < end:\n"
        f"    with open({str(beat)!r}, 'a') as fh:\n"
        "        fh.write('.')\n"
        "    time.sleep(0.05)\n"
    )
    req = BurstJobRequest(
        run_id="contract-cancel",
        title="cancel",
        bundle=bundle,
        tasks=[TaskSpec(cmd=[sys.executable, "-c", write_forever])],
        target_config=dict(target_config),
    )
    handle = backend.start(req)
    deadline = time.monotonic() + 20.0
    while not (beat.is_file() and beat.stat().st_size) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert beat.is_file(), "the command never started writing"
    backend.cancel(handle, target_config)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        poll = backend.poll(handle, {}, target_config)
        if poll.done:
            break
        time.sleep(0.1)
    assert poll.done, "cancelled job did not terminate promptly"
    written = beat.stat().st_size
    time.sleep(1.0)
    assert beat.stat().st_size == written, "the command still writes after cancel"


ContractCheck = Callable[[BurstBackend, Mapping[str, Any], Path], None]

BACKEND_CONTRACT_CHECKS: list[tuple[str, ContractCheck]] = [
    ("contract_version", check_contract_version),
    ("green_and_red_exit_codes", check_green_and_red_exit_codes),
    ("workspace_fidelity", check_workspace_fidelity),
    ("orphan_process_cleanup", check_orphan_process_cleanup),
    ("artifacts_roundtrip", check_artifacts_roundtrip),
    ("cancel", check_cancel),
]

__all__ = ["BACKEND_CONTRACT_CHECKS", "os"]
