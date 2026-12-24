"""The verdict belongs to what the caller asked for, whichever route runs it."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from dop_burst.bundle import compute_repo_id
from dop_burst.cli import app
from dop_burst.cost import burst_cache_dir
from dop_burst.policy import (
    DAILY_USD_ENV,
    BurstPolicy,
    BurstRoute,
    CostLimits,
    TargetPolicy,
    load_burst_policy,
    policy_state_path,
    resolve_effective_policy,
)
from dop_burst.protocols import CANCELLED_EXIT, REMOTE_FAILED_EXIT, BurstBackend, TaskSpec
from dop_burst.runner import decide_route, execute_burst
from dop_burst.slots import read_finished_runs
from dop_burst.testing import FakeBurstBackend
from dop_burst_local.backend import IsolatedDirBackend


def _init_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    for name in ("a", "b"):
        (repo / name).mkdir(parents=True)
        (repo / name / f"only-in-{name}").write_text("x\n", encoding="utf-8")
    (repo / ".gitignore").write_text("build/\n", encoding="utf-8")
    for args in (
        ["init", "-q", "-b", "main"],
        ["add", "-A"],
        ["-c", "user.name=t", "-c", "user.email=t@local", "commit", "-q", "-m", "init"],
    ):
        subprocess.run(["git", *args], cwd=repo, check=True)
    return repo


def _policy(
    mode: str = "always", *, day_usd: float = 3.0, options: dict[str, Any] | None = None
) -> BurstPolicy:
    return BurstPolicy(
        targets={
            "box": TargetPolicy(
                backend="fake", limits=CostLimits(day_usd=day_usd), options=options or {}
            )
        },
        routes={"default": BurstRoute(mode=mode, prefer=["box"])},  # type: ignore[arg-type]
    )


def _run(
    cmd: list[str],
    cwd: Path,
    tmp_path: Path,
    *,
    policy: BurstPolicy | None = None,
    backend: BurstBackend | None = None,
    **kwargs: Any,
) -> tuple[int, str]:
    """Run `cmd` and return the exit code with everything written to stderr."""
    chosen = backend or FakeBurstBackend()
    errors: list[str] = []
    code, _ = execute_burst(
        cmd=cmd,
        cwd=cwd,
        policy=policy or _policy(),
        cache_dir=tmp_path / "cache",
        backend_loader=lambda _: chosen,
        poll_interval_seconds=0.02,
        quiet=True,
        write_err=errors.append,
        **kwargs,
    )
    return code, "".join(errors)


def _task(key: str, script: str) -> TaskSpec:
    return TaskSpec(key=key, cmd=["sh", "-c", script])


# Extra tasks on the local route


@pytest.mark.parametrize(
    "policy, kwargs",
    [
        (_policy("always", day_usd=0.0), {}),
        (_policy("always"), {"env": {"DOP_BURST": "0"}}),
        (_policy("when-busy"), {}),
        (_policy("never"), {}),
    ],
    ids=["cost brake", "kill switch", "slots free", "never"],
)
def test_a_local_run_executes_every_extra_task_and_judges_all(
    tmp_path: Path, policy: BurstPolicy, kwargs: dict[str, Any]
) -> None:
    repo = _init_repo(tmp_path)
    second = tmp_path / "second-ran"
    third = tmp_path / "third-ran"

    code, _ = _run(
        ["true"],
        repo,
        tmp_path,
        policy=policy,
        extra_tasks=[
            _task("e2e", f"touch {second}; echo from-e2e; exit 9"),
            _task("lint", f"touch {third}"),
        ],
        **kwargs,
    )

    assert code == 9
    assert second.exists() and third.exists()
    (done,) = read_finished_runs(tmp_path / "cache")
    assert (done.mode, done.exit_code) == ("local", 9)
    assert done.log_path is not None
    log = Path(done.log_path).read_text(encoding="utf-8")
    assert "── e2e task ──\nfrom-e2e\n" in log
    assert "── lint task ──\n" in log


def test_a_red_primary_task_wins_and_the_extra_task_still_runs(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    ran = tmp_path / "ran"

    code, _ = _run(
        ["sh", "-c", "printf no-newline; exit 3"],
        repo,
        tmp_path,
        policy=_policy("never"),
        extra_tasks=[_task("e2e", f"touch {ran}")],
    )

    assert code == 3
    assert ran.exists()
    (done,) = read_finished_runs(tmp_path / "cache")
    assert "no-newline\n── e2e task ──\n" in Path(str(done.log_path)).read_text(encoding="utf-8")


def test_a_cancel_between_local_tasks_starts_no_further_task(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    cache = tmp_path / "cache"
    ran = tmp_path / "ran"

    code, _ = _run(
        ["sh", "-c", f'touch "{cache}/runs/$DOP_BURST_RUN_ID.cancel"'],
        repo,
        tmp_path,
        policy=_policy("never"),
        extra_tasks=[_task("e2e", f"touch {ran}")],
    )

    assert code == CANCELLED_EXIT
    assert not ran.exists()


@pytest.mark.parametrize("mode", ["never", "always"])
def test_env_reaches_extra_tasks_on_both_routes(tmp_path: Path, mode: str) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()

    code, _ = _run(
        ["true"],
        repo,
        tmp_path,
        policy=_policy(mode),
        backend=fake,
        extra_env={"FLAVOUR": "mint"},
        extra_tasks=[_task("e2e", 'test "$FLAVOUR" = mint')],
    )

    if mode == "never":
        assert code == 0
    else:
        assert [t.env for t in fake.started_requests[0].tasks] == [{"FLAVOUR": "mint"}] * 2


@pytest.mark.parametrize(
    "kwargs, said",
    [
        ({"extra_tasks": [_task("run", "true")]}, "'run'"),
        ({"extra_tasks": [_task("e2e", "true"), _task("e2e", "false")]}, "'e2e'"),
        (
            {"extra_tasks": [_task("e2e", "false")], "custom_definition": Path("d.yml")},
            "--definition",
        ),
    ],
    ids=["primary key", "repeated key", "definition"],
)
def test_extra_tasks_that_no_verdict_could_cover_are_refused(
    tmp_path: Path, kwargs: dict[str, Any], said: str
) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()

    code, errors = _run(["true"], repo, tmp_path, backend=fake, **kwargs)

    assert code == 2
    assert said in errors
    assert fake.started_requests == []


# The working directory


def test_a_local_run_from_a_subdirectory_runs_there(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)

    code, _ = _run(
        ["test", "-f", "only-in-b"],
        repo / "b",
        tmp_path,
        policy=_policy("never"),
        extra_tasks=[_task("e2e", "test -f only-in-b")],
    )

    assert code == 0


def test_every_task_sent_to_a_backend_changes_into_the_directory(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()
    check = "test -f only-in-b && exit 5"

    _run(["sh", "-c", check], repo / "b", tmp_path, backend=fake, extra_tasks=[_task("e", check)])

    # Every backend starts `TaskSpec.cmd` in the root of the unpacked workspace
    sent = fake.started_requests[0].tasks
    assert [subprocess.run(t.cmd, cwd=repo, check=False).returncode for t in sent] == [5, 5]


def test_a_command_from_the_root_is_sent_unchanged(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()

    _run(["pytest", "-q"], repo, tmp_path, backend=fake)

    assert fake.started_requests[0].tasks[0].cmd == ["pytest", "-q"]


def test_an_isolated_run_from_a_subdirectory_runs_there(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)

    code, errors = _run(
        ["test", "-f", "only-in-b"], repo / "b", tmp_path, backend=IsolatedDirBackend()
    )

    assert code == 0, errors


def test_a_directory_the_bundle_lacks_gives_no_verdict(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    (repo / "build").mkdir()

    code, _ = _run(["true"], repo / "build", tmp_path, backend=IsolatedDirBackend())

    assert code == REMOTE_FAILED_EXIT
    (done,) = read_finished_runs(tmp_path / "cache")
    log = Path(str(done.log_path)).read_text(encoding="utf-8")
    assert "directory build is not in the bundle" in log


def test_a_run_with_extra_tasks_leaves_the_expected_time_of_the_command_alone(
    tmp_path: Path,
) -> None:
    repo = _init_repo(tmp_path)
    extra = [_task("e2e", "true")]
    _run(["true"], repo, tmp_path, policy=_policy("never"), extra_tasks=extra)

    def reason(extra_tasks: list[TaskSpec] | None) -> str:
        return decide_route(
            policy=_policy("when-busy"),
            cmd=["true"],
            repo_id=compute_repo_id(repo),
            cache_dir=tmp_path / "cache",
            extra_tasks=extra_tasks,
            label="true",
            backend_loader=lambda _: FakeBurstBackend(),
        ).reason

    assert "under_minutes" in reason(extra)
    assert "workers free" in reason(None)


# The content key


def test_the_same_call_reuses_the_finished_run(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()
    policy = _policy(options={"image_tag": "base", "prepare_cmd": ["true"]})

    for _ in range(2):
        _run(["pytest"], repo / "a", tmp_path, policy=policy, backend=fake)

    assert len(fake.started_requests) == 1


def test_a_red_result_is_not_reused(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend(exit_code=1)
    policy = _policy(options={"image_tag": "base", "prepare_cmd": ["true"]})

    codes = [
        _run(["pytest"], repo / "a", tmp_path, policy=policy, backend=fake)[0] for _ in range(2)
    ]

    assert codes == [1, 1]
    assert len(fake.started_requests) == 2


def test_a_call_reattaches_to_a_run_in_progress(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend(exit_code=0)
    policy = _policy(options={"image_tag": "base", "prepare_cmd": ["true"]})
    cache = tmp_path / "cache"

    code, _ = _run(["pytest"], repo / "a", tmp_path, policy=policy, backend=fake)
    assert code == 0
    assert len(fake.started_requests) == 1

    rec_files = list((cache / "remote-records").glob("*.json"))
    assert len(rec_files) == 1
    raw = json.loads(rec_files[0].read_text(encoding="utf-8"))
    raw["finished"] = False
    raw.pop("exit_code", None)
    raw.pop("artifacts_dir", None)
    rec_files[0].write_text(json.dumps(raw), encoding="utf-8")

    code, err = _run(["pytest"], repo / "a", tmp_path, policy=policy, backend=fake)
    assert code == 0
    assert len(fake.started_requests) == 1
    assert "re-attaching to" in err


def test_another_directory_does_not_reuse_the_result(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()

    for where in (repo / "a", repo / "b", repo):
        _run(["pytest"], where, tmp_path, backend=fake)

    assert len(fake.started_requests) == 3


@pytest.mark.parametrize(
    "before, after",
    [
        ({"prepare_cmd": ["true"]}, {"prepare_cmd": ["false"]}),
        ({"image": "runner:1"}, {"image": "runner:2"}),
        ({"image_tag": "base"}, {"image_tag": "next"}),
        ({}, {"machine_type": "c3d-highcpu-8"}),
    ],
    ids=["prepare_cmd", "image", "image_tag", "new option"],
)
def test_a_changed_target_option_does_not_reuse_the_result(
    tmp_path: Path, before: dict[str, Any], after: dict[str, Any]
) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()

    for options in (before, after):
        _run(["pytest"], repo, tmp_path, policy=_policy(options=options), backend=fake)

    assert len(fake.started_requests) == 2


_OLD_IMAGE, _NEW_IMAGE = "base:\n  image: ubuntu:22.04\n", "base:\n  image: ubuntu:24.04\n"


@pytest.mark.parametrize(
    "options, edited",
    [
        ({}, ".rwx/ci.yml"),
        ({"definition": ".rwx/ci.yml"}, ".rwx/ci.yml"),
        ({}, ".rwx/scripts/setup.sh"),
        ({"definition": "build/ci.yml"}, "build/ci.yml"),
    ],
    ids=["default definition", "named definition", "file beside it", "git-ignored definition"],
)
def test_a_changed_runner_file_outside_the_tree_does_not_reuse_the_result(
    tmp_path: Path, options: dict[str, Any], edited: str
) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()
    path = repo / edited
    path.parent.mkdir(parents=True, exist_ok=True)

    for text in (_OLD_IMAGE, _OLD_IMAGE, _NEW_IMAGE):
        path.write_text(text, encoding="utf-8")
        _run(["pytest"], repo, tmp_path, policy=_policy(options=options), backend=fake)

    assert len(fake.started_requests) == 2


def test_the_temporary_definition_of_a_parallel_launch_leaves_the_key_alone(
    tmp_path: Path,
) -> None:
    repo = _init_repo(tmp_path)
    fake = FakeBurstBackend()

    _run(["pytest"], repo, tmp_path, backend=fake)
    (repo / ".rwx").mkdir()
    (repo / ".rwx" / ".dop-burst-rwx-1-abc123.yml").write_text(_OLD_IMAGE, encoding="utf-8")
    _run(["pytest"], repo, tmp_path, backend=fake)

    assert len(fake.started_requests) == 1


# Unknown names


def _write_policy(tmp_path: Path, burst: dict[str, Any]) -> Path:
    path = tmp_path / "policy.yaml"
    path.write_text(json.dumps({"burst": burst}), encoding="utf-8")
    return path


_BOX = {"box": {"backend": "isolated"}}


def _cli(policy: Path, *args: str) -> Any:
    return CliRunner().invoke(app, ["--policy", str(policy), *args])


@pytest.mark.parametrize(
    "burst, args, said",
    [
        ({"targets": _BOX}, ["--target", "nosuch"], "unknown target 'nosuch'"),
        ({"targets": _BOX}, ["--local", "--target", "nosuch"], "unknown target 'nosuch'"),
        ({"targets": _BOX}, ["--dry-run", "--target", "nosuch"], "unknown target 'nosuch'"),
        ({"targets": _BOX}, ["--always", "--route", "tpyo"], "unknown route 'tpyo'"),
        (
            {"targets": _BOX, "routes": {"default": {"prefer": ["bxo"]}}},
            ["--always"],
            "unknown target 'bxo'",
        ),
        ({"targets": _BOX, "default_route": "tpyo"}, ["--always"], "unknown route 'tpyo'"),
    ],
    ids=["target", "target of a local run", "dry run", "route", "prefer entry", "default_route"],
)
def test_an_unknown_target_or_route_exits_2_and_runs_nothing(
    tmp_path: Path, burst: dict[str, Any], args: list[str], said: str
) -> None:
    ran = tmp_path / "ran"

    result = _cli(_write_policy(tmp_path, burst), *args, "--json", "--", "touch", str(ran))

    assert result.exit_code == 2, result.output
    assert said in result.stderr
    assert result.stdout == ""
    assert not ran.exists()


def test_an_unreadable_state_hides_routes_so_only_the_target_is_checked(tmp_path: Path) -> None:
    path = policy_state_path(burst_cache_dir())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{", encoding="utf-8")
    policy = _write_policy(tmp_path, {"targets": _BOX})

    route = _cli(policy, "--always", "--route", "tpyo", "--", "true")
    target = _cli(policy, "--always", "--target", "nosuch", "--", "true")

    assert route.exit_code == 0, route.output
    assert "-> local (unreadable policy state" in route.stderr
    assert target.exit_code == 2, target.output


def test_targets_without_a_routes_section_stay_usable(tmp_path: Path) -> None:
    result = _cli(_write_policy(tmp_path, {"targets": _BOX}), "--local", "--", "true")

    assert result.exit_code == 0, result.output


# Unreadable policy state and limits that are not numbers


@pytest.mark.parametrize(
    "state",
    [
        '{"overrides": {"day_usd": 0}, "added_later": 1}',
        "{half a fi",
        '{"overrides": {"day_usd": null}}',
        '{"overrides": {"day_usd": NaN}}',
        '{"overrides": {"no_such_key": 1}}',
    ],
    ids=["unknown field", "not json", "null limit", "nan limit", "unknown override"],
)
def test_an_unreadable_policy_state_keeps_the_run_local_and_says_so(
    tmp_path: Path, state: str
) -> None:
    path = policy_state_path(burst_cache_dir())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(state, encoding="utf-8")
    policy = _write_policy(tmp_path, {"targets": _BOX})

    result = _cli(policy, "--always", "--target", "box", "--", "true")

    assert result.exit_code == 0, result.output
    assert "-> local (unreadable policy state" in result.stderr
    assert "--reset-policy" in result.stderr

    shown = _cli(policy, "--policy-show", "--json")
    assert "unreadable policy state" in json.loads(shown.stdout)["broken_reason"]

    for change in (["--set-override", "week=1"], ["--unset-override", "day"]):
        refused = _cli(policy, *change)
        assert refused.exit_code == 2, refused.output
    assert path.read_text(encoding="utf-8") == state

    assert _cli(policy, "--reset-policy").exit_code == 0
    assert not path.exists()


def test_a_state_change_of_an_unreadable_profile_state_is_refused(tmp_path: Path) -> None:
    path = policy_state_path(burst_cache_dir())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("[]", encoding="utf-8")
    policy = _write_policy(tmp_path, {"profiles": {"calm": {}}})

    for change in (["--set-profile", "calm"], ["--next-profile"]):
        refused = _cli(policy, *change)
        assert refused.exit_code == 2, refused.output
    assert path.read_text(encoding="utf-8") == "[]"


@pytest.mark.parametrize("value", ["nan", "inf"])
def test_a_limit_that_is_not_a_finite_number_is_refused(tmp_path: Path, value: str) -> None:
    refused = _cli(tmp_path / "none.yaml", "--set-override", f"day={value}")
    assert refused.exit_code == 2, refused.output
    assert not policy_state_path(burst_cache_dir()).exists()

    for where in (
        {"targets": {"box": {"backend": "fake", "limits": {"day_usd": f".{value}"}}}},
        {"profiles": {"calm": {"limits": {"month_usd": f".{value}"}}}},
    ):
        text = json.dumps({"burst": where}).replace(f'".{value}"', f".{value}")
        path = tmp_path / "policy.yaml"
        path.write_text(text, encoding="utf-8")
        with pytest.raises(ValueError, match="finite"):
            load_burst_policy(path, env={})


@pytest.mark.parametrize("value", ["nan", "inf"])
def test_a_limit_variable_that_is_not_finite_leaves_the_policy_limit(
    tmp_path: Path, value: str
) -> None:
    env = {DAILY_USD_ENV: value}
    path = _write_policy(
        tmp_path, {"targets": {"box": {"backend": "fake", "limits": {"day_usd": 0}}}}
    )

    loaded, _ = load_burst_policy(path, env=env)
    effective = resolve_effective_policy(loaded, tmp_path / "cache", env=env)

    assert loaded.targets["box"].limits.day_usd == 0.0
    assert effective.policy.targets["box"].limits.day_usd == 0.0
    assert effective.env_problems == [f"{DAILY_USD_ENV}={value} is not a valid amount"]
