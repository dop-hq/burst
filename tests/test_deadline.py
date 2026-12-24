"""A remote run ends even when its backend cannot be read, and a closed stdout stops nothing."""

from __future__ import annotations

import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from dop_burst import runner
from dop_burst.cost import read_cost_entries
from dop_burst.policy import BurstPolicy, BurstRoute, TargetPolicy
from dop_burst.protocols import REMOTE_FAILED_EXIT, BurstHandle, BurstPoll, TaskOutcome
from dop_burst.runner import execute_burst
from dop_burst.slots import list_active_runs, read_finished_runs
from dop_burst.testing import FakeBurstBackend


class _Clock:
    """Wall and monotonic time that only `sleep` moves."""

    def __init__(self) -> None:
        self.start = self.now = time.time()

    def time(self) -> float:
        return self.now

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds
        assert self.now - self.start < 1_000_000, "the run never ends"


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    fake = _Clock()
    monkeypatch.setattr(runner, "time", fake)
    return fake


class _Unreadable(FakeBurstBackend):
    """Fails the first `failures` polls, by report or by exception."""

    def __init__(self, failures: int = 10**9, *, raising: bool = False) -> None:
        super().__init__()
        self.failures = failures
        self.raising = raising
        self.polled = 0

    def poll(
        self, handle: BurstHandle, cursor: Mapping[str, int], target_config: Mapping[str, Any]
    ) -> BurstPoll:
        self.polled += 1
        if self.polled > self.failures:
            return super().poll(handle, cursor, target_config)
        if self.raising:
            raise RuntimeError(f"login expired ({self.polled})")
        return BurstPoll(
            done=False, poll_error=f"login expired ({self.polled})", cursor=dict(cursor)
        )


class _NeverDone(FakeBurstBackend):
    """Readable, but the task stays open; every `flaky`th poll fails."""

    def __init__(self, *, flaky: int = 0, meta: dict[str, Any] | None = None) -> None:
        super().__init__()
        self.flaky = flaky
        self.meta = meta or {}
        self.polled = 0

    def start(self, req: Any) -> BurstHandle:
        return super().start(req).model_copy(update={"meta": self.meta})

    def poll(
        self, handle: BurstHandle, cursor: Mapping[str, int], target_config: Mapping[str, Any]
    ) -> BurstPoll:
        self.polled += 1
        error = "no network" if self.flaky and self.polled % self.flaky == 0 else None
        return BurstPoll(
            done=False, poll_error=error, tasks={"run": TaskOutcome(key="run", done=False)}
        )


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "f.txt").write_text("x\n", encoding="utf-8")
    for args in (["init", "-q"], ["add", "."], ["commit", "-qm", "init"]):
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=repo, check=True
        )
    return repo


def _policy(mode: str = "always") -> BurstPolicy:
    return BurstPolicy(
        targets={"box": TargetPolicy(backend="fake", timeout_minutes=10)},
        routes={"default": BurstRoute(mode=mode, prefer=["box"])},  # type: ignore[arg-type]
    )


def _run(tmp_path: Path, backend: FakeBurstBackend, **kwargs: Any) -> tuple[int, list[str]]:
    errors: list[str] = []
    kwargs.setdefault("write_out", lambda _: None)
    code, _ = execute_burst(
        cmd=["true"],
        cwd=_repo(tmp_path),
        policy=_policy(),
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: backend,
        write_err=errors.append,
        poll_interval_seconds=10.0,
        **kwargs,
    )
    return code, errors


@pytest.mark.parametrize("raising", [False, True])
def test_repeated_unreadable_polls_end_the_run_with_the_last_error(
    tmp_path: Path, clock: _Clock, raising: bool
) -> None:
    backend = _Unreadable(raising=raising)
    code, errors = _run(tmp_path, backend)

    assert code == REMOTE_FAILED_EXIT
    assert backend.polled == runner.MAX_UNREADABLE_POLLS
    assert len(backend.cancelled_handles) == 1
    last = f"login expired ({runner.MAX_UNREADABLE_POLLS})"
    assert last in "".join(errors)
    [finished] = read_finished_runs(tmp_path / "cache")
    assert last in finished.error
    [entry] = read_cost_entries(tmp_path / "cache")
    assert entry.cost_usd > 0
    assert not list_active_runs(tmp_path / "cache")


def test_a_readable_poll_starts_the_count_again(tmp_path: Path, clock: _Clock) -> None:
    code, _ = _run(tmp_path, _Unreadable(failures=runner.MAX_UNREADABLE_POLLS - 1))
    assert code == 0


@pytest.mark.parametrize("flaky", [0, 2])
def test_a_run_past_its_timeout_and_reserve_ends_with_78(
    tmp_path: Path, clock: _Clock, flaky: int
) -> None:
    backend = _NeverDone(flaky=flaky)
    code, errors = _run(tmp_path, backend)

    assert code == REMOTE_FAILED_EXIT
    assert len(backend.cancelled_handles) == 1
    limit = 600 + runner.RUN_RESERVE_SECONDS
    assert limit <= clock.now - clock.start <= limit + 30
    assert ("no network" in "".join(errors)) is bool(flaky)


def test_a_backend_that_needs_longer_names_its_own_reserve(tmp_path: Path, clock: _Clock) -> None:
    code, _ = _run(tmp_path, _NeverDone(meta={"reserve_seconds": 5000}))
    assert code == REMOTE_FAILED_EXIT
    assert clock.now - clock.start >= 5600


class _ClosedPipe:
    def write(self, text: str) -> int:
        raise BrokenPipeError

    def flush(self) -> None:
        raise BrokenPipeError


def test_a_closed_stdout_leaves_a_remote_run_attended(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _broken(_: str) -> None:
        raise BrokenPipeError

    backend = FakeBurstBackend(exit_code=3)
    code, _ = _run(tmp_path, backend, write_out=_broken)
    assert code == 3


def test_a_closed_stdout_neither_blocks_a_local_run_nor_cuts_its_log(tmp_path: Path) -> None:
    """A real pipe whose reader leaves after one line, with more output than it can buffer."""
    script = (
        "import sys\n"
        "from pathlib import Path\n"
        "from dop_burst.policy import BurstPolicy\n"
        "from dop_burst.runner import execute_burst\n"
        "code, _ = execute_burst(\n"
        "    cmd=[sys.executable, '-c', 'print((\"x\" * 99 + chr(10)) * 5000 + \"end\")'],\n"
        "    cwd=Path(sys.argv[1]), policy=BurstPolicy(), cache_dir=Path(sys.argv[2]),\n"
        "    artifacts_out=Path(sys.argv[3]), mode_override='never',\n"
        ")\n"
        "sys.exit(code)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", script, str(_repo(tmp_path)), str(tmp_path / "cache"),
         str(tmp_path / "art")],
        stdout=subprocess.PIPE,
    )
    assert proc.stdout is not None
    proc.stdout.readline()
    proc.stdout.close()
    try:
        assert proc.wait(timeout=30) == 0
    finally:
        proc.kill()
    assert (tmp_path / "art" / "log.txt").read_text(encoding="utf-8").rstrip().endswith("end")
