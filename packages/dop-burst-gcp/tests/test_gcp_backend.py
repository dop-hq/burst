"""Unit tests for GcpBurstBackend with in-memory fake GCS and Cloud Run v2 transports."""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
import tarfile
import types
from pathlib import Path
from typing import Any

import pytest

from dop_burst.bundle import create_workspace_bundle
from dop_burst.plugin import (
    RUN_RESERVE_SECONDS,
    SETUP_RESERVE_SECONDS,
    BurstJobRequest,
    TaskSpec,
    build_wrapper_script,
)
from dop_burst_gcp.backend import GcpBurstBackend
from dop_burst_gcp.batch import execution_from_job, preempted_tasks
from dop_burst_gcp.cloud_run import CloudRunClient, CloudRunError
from dop_burst_gcp.image import CONTAINER_ENTRY_PY, _copy_image_includes
from dop_burst_gcp.pricing import cost_for
from dop_burst_gcp.spot import GcpSpotBurstBackend


class FakeGcs:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.upload_counts: dict[str, int] = {}

    def object_exists(self, bucket: str, key: str) -> bool:
        return (bucket, key) in self.objects

    def upload_bytes(self, bucket: str, key: str, data: bytes, *, content_type: str = "") -> None:
        self.objects[(bucket, key)] = data
        self.upload_counts[key] = self.upload_counts.get(key, 0) + 1

    def upload_file(self, bucket: str, key: str, path: Path, *, content_type: str = "") -> None:
        self.upload_bytes(bucket, key, path.read_bytes(), content_type=content_type)

    def download_bytes(self, bucket: str, key: str) -> bytes | None:
        return self.objects.get((bucket, key))

    def download_range(self, bucket: str, key: str, offset: int) -> bytes:
        raw = self.objects.get((bucket, key))
        if raw is None or offset >= len(raw):
            return b""
        return raw[offset:]


class FakeCloudRun:
    def __init__(self) -> None:
        self.ensured_jobs: list[dict[str, Any]] = []
        self.runs: list[dict[str, Any]] = []
        self.cancelled: list[str] = []
        self.completed: bool = False
        self.conditions: list[dict[str, Any]] = []
        self.system_log: str | None = None

    def final_system_log(self, execution: dict[str, Any]) -> str | None:
        return self.system_log

    def ensure_job(self, **kwargs: Any) -> dict[str, Any]:
        self.ensured_jobs.append(kwargs)
        return {"name": kwargs["job_id"]}

    def run_job(self, **kwargs: Any) -> tuple[str, str | None]:
        self.runs.append(kwargs)
        exec_name = (
            f"projects/{kwargs['project']}/locations/{kwargs['region']}"
            f"/jobs/{kwargs['job_id']}/executions/exec-{len(self.runs)}"
        )
        return exec_name, f"https://console.cloud.google.com/run/{exec_name}"

    def get_execution(self, execution_name: str) -> dict[str, Any]:
        return (
            {
                "name": execution_name,
                "startTime": "2026-12-15T13:58:30.250000Z",
                "completionTime": "2026-12-15T14:00:00.250000Z",
                "conditions": self.conditions,
            }
            if self.completed
            else {"name": execution_name}
        )

    def cancel_execution(self, execution_name: str) -> dict[str, Any]:
        self.cancelled.append(execution_name)
        return {}


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.email", "test@local"], cwd=str(repo), check=True)
    (repo / "hello.txt").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), check=True)


def test_gcp_backend_caches_base_tree_streams_logs_and_fetches_artifacts(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    gcs = FakeGcs()
    run = FakeCloudRun()
    backend = GcpBurstBackend(gcs=gcs, cloud_run=run)  # type: ignore[arg-type]

    cfg = {
        "project": "example-gcp-project",
        "region": "europe-west3",
        "bucket": "example-gcp-project-dop-burst",
        "target_name": "gcp-ultra",
    }

    b1 = create_workspace_bundle(repo, tmp_path / "b1")
    req1 = BurstJobRequest(
        run_id="r-1",
        title="first",
        bundle=b1,
        tasks=[TaskSpec(cmd=["pytest"], cpus=2, memory_gib=4)],
        target_config=cfg,
    )
    h1 = backend.start(req1)
    assert len(run.ensured_jobs) == 1
    assert re.fullmatch(r"dop-burst-base-2c-4g-[0-9a-f]{8}", run.ensured_jobs[0]["job_id"])
    # Verify NO command strings were stuffed into Cloud Run env overrides
    assert set(run.runs[0]["env_vars"].keys()) == {"DOP_BURST_BUCKET", "DOP_BURST_RUN_ID"}

    base_key = f"cache/trees/{b1.repo_id}/{b1.base_sha}.tar.gz"
    assert gcs.upload_counts[base_key] == 1

    # Second run on same HEAD must reuse cached base archive (0 extra upload)
    b2 = create_workspace_bundle(repo, tmp_path / "b2")
    req2 = BurstJobRequest(
        run_id="r-2",
        title="second",
        bundle=b2,
        tasks=[TaskSpec(cmd=["pytest"], cpus=2, memory_gib=4)],
        target_config=cfg,
    )
    backend.start(req2)
    assert gcs.upload_counts[base_key] == 1

    # Simulate live log + completion + artifact tar
    gcs.upload_bytes("example-gcp-project-dop-burst", "runs/r-1/live/run.log", b"line 1\n")
    p1 = backend.poll(h1, {}, cfg)
    assert not p1.done
    assert p1.log_chunks["run"] == "line 1\n"

    gcs.upload_bytes("example-gcp-project-dop-burst", "runs/r-1/live/run.log", b"line 1\nline 2\n")
    gcs.upload_bytes(
        "example-gcp-project-dop-burst",
        "runs/r-1/artifacts/result-run.json",
        json.dumps({"exit_code": 0, "duration_seconds": 12.0}).encode("utf-8"),
    )
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo("tree.txt")
        payload = f"{b1.expected_tree}\n".encode()
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    gcs.upload_bytes(
        "example-gcp-project-dop-burst",
        "runs/r-1/artifacts/run.tar.gz",
        buf.getvalue(),
    )

    run.completed = True
    p2 = backend.poll(h1, p1.cursor, cfg)
    assert p2.done
    assert p2.log_chunks["run"] == "line 2\n"
    assert p2.tasks["run"].exit_code == 0
    assert p2.measured_cost_usd == cost_for(2, 4, 90.0)  # container time, not the 12 s body

    art_dest = tmp_path / "fetched"
    backend.fetch_artifacts(h1, art_dest, cfg)
    assert (art_dest / "tree.txt").read_text(encoding="utf-8").strip() == b1.expected_tree

    backend.cancel(h1, cfg)
    assert run.cancelled == [h1.execution_id]


def test_a_short_task_costs_the_billed_minute() -> None:
    assert cost_for(8, 16, 5.0) == cost_for(8, 16, 60.0)


@pytest.mark.parametrize("backend_type", [GcpBurstBackend, GcpSpotBurstBackend])
def test_a_split_is_estimated_at_the_size_every_task_starts_with(
    backend_type: type[GcpBurstBackend],
) -> None:
    backend = backend_type()
    wide = TaskSpec(cmd=["a"], cpus=8, memory_gib=16)
    narrow = TaskSpec(key="e2e", cmd=["b"], cpus=2, memory_gib=4)

    estimate = backend.estimate_cost_usd([wide, narrow], 600.0, {})

    assert estimate == pytest.approx(backend.estimate_cost_usd([wide, wide], 600.0, {}))


def test_more_cpus_than_cloud_run_allows_fail_before_any_upload(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    gcs = FakeGcs()
    backend = GcpBurstBackend(gcs=gcs, cloud_run=FakeCloudRun())  # type: ignore[arg-type]
    req = BurstJobRequest(
        run_id="r-16",
        title="too wide",
        bundle=create_workspace_bundle(repo, tmp_path / "b"),
        tasks=[TaskSpec(cmd=["pytest"], cpus=16, memory_gib=16)],
        target_config={"project": "p"},
    )
    with pytest.raises(ValueError, match="at most 8 vCPUs"):
        backend.start(req)
    assert gcs.objects == {}


@pytest.mark.parametrize("where", ["operation", "execution", "nowhere"])
def test_run_job_links_to_the_log_uri_cloud_run_names(
    where: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    name = "projects/p/locations/r/jobs/j/executions/j-abc"
    link = {"logUri": "https://console.cloud.google.com/logs/viewer?x=1"}

    def respond(method: str, url: str, body: Any = None) -> dict[str, Any]:
        if method == "POST":
            return {"metadata": {"name": name, **(link if where == "operation" else {})}}
        return {"name": name, **(link if where == "execution" else {})}

    client = CloudRunClient(None)  # type: ignore[arg-type]
    monkeypatch.setattr(client, "_request_json", respond)
    _, url = client.run_job(
        project="p", region="r", job_id="j", task_count=1, timeout_seconds=60, env_vars={}
    )
    if where == "nowhere":
        assert url is not None and "/j-abc/" in url
    else:
        assert url == link["logUri"]


def test_an_image_include_that_matches_nothing_fails(tmp_path: Path) -> None:
    (tmp_path / "package.json").write_text("{}", encoding="utf-8")
    dest = tmp_path / "dest"
    _copy_image_includes(tmp_path, dest, ["package.json"])
    assert (dest / "package.json").is_file()
    with pytest.raises(ValueError, match="missing/\\*"):
        _copy_image_includes(tmp_path, dest, ["missing/*"])


class _RotatingTokenProvider:
    def __init__(self, tokens: list[str]) -> None:
        self._tokens = list(tokens)
        self.index = 0
        self.invalidated = 0

    def get_token(self) -> str:
        return self._tokens[self.index]

    def invalidate(self) -> None:
        self.invalidated += 1
        if self.index + 1 < len(self._tokens):
            self.index += 1


class _FakeHttpResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> _FakeHttpResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None


def test_token_provider_invalidate_forces_refetch(monkeypatch: pytest.MonkeyPatch) -> None:
    from dop_burst_gcp.auth import GcloudTokenProvider

    calls = 0

    def fake_run(cmd: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        nonlocal calls
        calls += 1
        return subprocess.CompletedProcess(cmd, 0, stdout=f"tok-{calls}\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    provider = GcloudTokenProvider(ttl_seconds=2700.0)
    assert provider.get_token() == "tok-1"
    assert provider.get_token() == "tok-1"
    assert calls == 1
    provider.invalidate()
    assert provider.get_token() == "tok-2"
    assert calls == 2


def test_cloud_run_retries_once_on_401(monkeypatch: pytest.MonkeyPatch) -> None:
    import urllib.error
    import urllib.request

    seen_auth: list[str] = []

    def fake_urlopen(req: urllib.request.Request, timeout: float = 60.0) -> _FakeHttpResponse:
        auth = req.headers.get("Authorization", "")
        seen_auth.append(auth)
        if auth == "Bearer stale":
            raise urllib.error.HTTPError(
                req.full_url, 401, "Unauthorized", {}, io.BytesIO(b"UNAUTHENTICATED")  # type: ignore[arg-type]
            )
        return _FakeHttpResponse(200, json.dumps({"name": "exec-1"}).encode("utf-8"))

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    tokens = _RotatingTokenProvider(["stale", "fresh"])
    client = CloudRunClient(tokens)
    result = client.get_execution("projects/p/locations/r/jobs/j/executions/exec-1")
    assert result == {"name": "exec-1"}
    assert tokens.invalidated == 1
    assert seen_auth == ["Bearer stale", "Bearer fresh"]


def test_gcs_retries_once_on_401(monkeypatch: pytest.MonkeyPatch) -> None:
    import urllib.error
    import urllib.request

    from dop_burst_gcp.gcs import GcsClient

    seen_auth: list[str] = []

    def fake_urlopen(req: urllib.request.Request, timeout: float = 60.0) -> _FakeHttpResponse:
        auth = req.headers.get("Authorization", "")
        seen_auth.append(auth)
        if auth == "Bearer stale":
            raise urllib.error.HTTPError(
                req.full_url, 401, "Unauthorized", {}, io.BytesIO(b"Invalid Credentials")  # type: ignore[arg-type]
            )
        return _FakeHttpResponse(200, b"log-chunk")

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    tokens = _RotatingTokenProvider(["stale", "fresh"])
    client = GcsClient(tokens)
    assert client.download_range("bucket", "runs/r/live/run.log", 0) == b"log-chunk"
    assert tokens.invalidated == 1
    assert seen_auth == ["Bearer stale", "Bearer fresh"]


def test_cloud_run_raises_when_401_persists(monkeypatch: pytest.MonkeyPatch) -> None:
    import urllib.error
    import urllib.request

    def fake_urlopen(req: urllib.request.Request, timeout: float = 60.0) -> _FakeHttpResponse:
        raise urllib.error.HTTPError(
            req.full_url, 401, "Unauthorized", {}, io.BytesIO(b"still invalid")  # type: ignore[arg-type]
        )

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    tokens = _RotatingTokenProvider(["stale", "also-stale"])
    client = CloudRunClient(tokens)
    with pytest.raises(RuntimeError, match="failed \\(401\\)"):
        client.get_execution("projects/p/locations/r/jobs/j/executions/exec-1")
    assert tokens.invalidated == 1


class FakeBatch:
    def __init__(self) -> None:
        self.jobs: list[dict[str, Any]] = []
        self.execution: dict[str, Any] = {}

    def create_job(self, **kwargs: Any) -> tuple[str, str]:
        self.jobs.append(kwargs)
        return f"projects/p/locations/r/jobs/{kwargs['job_id']}", "https://console"

    def get_execution(self, name: str) -> dict[str, Any]:
        return self.execution

    def cancel_execution(self, name: str) -> dict[str, Any]:
        return {}


def test_spot_runs_sixteen_cpus_on_a_spot_vm_and_reports_preemption(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    gcs = FakeGcs()
    batch = FakeBatch()
    backend = GcpSpotBurstBackend(gcs=gcs, batch=batch)  # type: ignore[arg-type]
    cfg = {"project": "p", "bucket": "b"}
    handle = backend.start(
        BurstJobRequest(
            run_id="20261223-r1",
            title="t",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=["pytest"], cpus=16, memory_gib=28)],
            target_config=cfg,
        )
    )
    job = batch.jobs[0]["job"]
    policy = job["allocationPolicy"]["instances"][0]["policy"]
    assert policy == {"machineType": "c3d-highcpu-16", "provisioningModel": "SPOT"}
    assert job["taskGroups"][0]["taskSpec"]["computeResource"]["cpuMilli"] == 16000

    gcs.upload_bytes("b", "runs/20261223-r1/artifacts/result-run.json", b'{"exit_code": 1}')
    batch.execution = {"completionTime": "x", "billedSeconds": 100.0, "preemptedTasks": [0]}
    poll = backend.poll(handle, {}, cfg)
    assert poll.failed_infrastructure
    assert poll.infra_error == "the Spot VM was preempted"
    assert poll.tasks["run"].exit_code is None

    batch.execution = {"state": "QUEUED"}
    assert not backend.poll(handle, {}, cfg).done
    stuck = backend.poll(handle, {}, {**cfg, "start_timeout_minutes": 0})
    assert stuck.done
    assert stuck.failed_infrastructure
    assert "no Spot VM started" in str(stuck.infra_error)


def test_only_the_task_whose_last_exit_is_the_preemption_is_lost() -> None:
    def task(index: int, *codes: int) -> dict[str, Any]:
        events = [{"description": f"Task failed with exit code {code}."} for code in codes]
        return {
            "name": f"projects/p/jobs/j/taskGroups/group0/tasks/{index}",
            "status": {"state": "FAILED", "statusEvents": events},
        }

    assert preempted_tasks([task(0, 50001, 1), task(1, 50001)]) == [1]
    done = {"status": {"state": "SUCCEEDED", "runDuration": "12.5s"}}
    assert execution_from_job(done)["billedSeconds"] == 12.5
    assert "completionTime" not in execution_from_job({"status": {"state": "RUNNING"}})


def test_a_command_over_its_limit_ends_with_124_and_its_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The platform allows longer than the command, so the runner reports the limit itself."""
    repo = tmp_path / "repo"
    _init_repo(repo)
    gcs = FakeGcs()
    cloud_run = FakeCloudRun()
    backend = GcpBurstBackend(gcs=gcs, cloud_run=cloud_run)  # type: ignore[arg-type]
    cfg = {"project": "p", "bucket": "b"}
    handle = backend.start(
        BurstJobRequest(
            run_id="r-timeout",
            title="t",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=["bash", "-c", "echo started; sleep 60"], timeout_seconds=1)],
            target_config=cfg,
        )
    )
    assert cloud_run.ensured_jobs[0]["default_timeout_seconds"] == 1 + SETUP_RESERVE_SECONDS
    assert cloud_run.runs[0]["timeout_seconds"] == 1 + SETUP_RESERVE_SECONDS

    wrapper_lib = types.ModuleType("wrapper_lib")
    exec(build_wrapper_script(), wrapper_lib.__dict__)
    monkeypatch.setitem(sys.modules, "wrapper_lib", wrapper_lib)
    entry = types.ModuleType("container_entry")
    exec(CONTAINER_ENTRY_PY.replace("/tmp/dop-burst", str(tmp_path / "vm")), entry.__dict__)

    def _download(_tokens: Any, bucket: str, key: str, dest: Path) -> None:
        raw = gcs.download_bytes(bucket, key)
        assert raw is not None
        dest.write_bytes(raw)

    entry.__dict__["gcs_download"] = _download
    entry.__dict__["gcs_upload_bytes"] = (
        lambda _tokens, bucket, key, data, content_type="": gcs.upload_bytes(bucket, key, data)
    )
    monkeypatch.setenv("DOP_BURST_BUCKET", "b")
    monkeypatch.setenv("DOP_BURST_RUN_ID", "r-timeout")
    assert entry.__dict__["main"]() == 124

    cloud_run.completed = True
    poll = backend.poll(handle, {}, cfg)
    backend.fetch_artifacts(handle, tmp_path / "art", cfg)

    assert poll.tasks["run"].exit_code == 124
    assert not poll.failed_infrastructure
    assert json.loads((tmp_path / "art" / "run.json").read_text())["exit_code"] == 124
    assert "started" in (tmp_path / "art" / "log.txt").read_text()


def test_a_retried_spot_task_gets_a_longer_reserve(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    backend = GcpSpotBurstBackend(gcs=FakeGcs(), batch=FakeBatch())  # type: ignore[arg-type]
    handle = backend.start(
        BurstJobRequest(
            run_id="r",
            title="t",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(cmd=["pytest"], timeout_seconds=1800)],
            target_config={"project": "p", "bucket": "b"},
        )
    )
    # one retry of the whole attempt, and the wait for a VM
    assert handle.meta["reserve_seconds"] == RUN_RESERVE_SECONDS + 1800 + 600 + 600


def _completed_without_results(
    tmp_path: Path, cloud_run: FakeCloudRun, gcs: FakeGcs, keys: list[str]
) -> tuple[GcpBurstBackend, Any]:
    repo = tmp_path / "repo"
    _init_repo(repo)
    backend = GcpBurstBackend(gcs=gcs, cloud_run=cloud_run)  # type: ignore[arg-type]
    handle = backend.start(
        BurstJobRequest(
            run_id="r-lost",
            title="t",
            bundle=create_workspace_bundle(repo, tmp_path / "bundle"),
            tasks=[TaskSpec(key=key, cmd=["pytest"]) for key in keys],
            target_config={"project": "p", "bucket": "b"},
        )
    )
    cloud_run.completed = True
    return backend, handle


def test_every_task_without_a_result_is_named(tmp_path: Path) -> None:
    gcs = FakeGcs()
    backend, handle = _completed_without_results(
        tmp_path, FakeCloudRun(), gcs, ["run", "e2e", "lint"]
    )
    gcs.upload_bytes("b", "runs/r-lost/artifacts/result-e2e.json", b'{"exit_code": 0}')

    poll = backend.poll(handle, {}, {"project": "p"})

    assert poll.failed_infrastructure
    assert poll.infra_error == (
        "missing result-run.json, result-lint.json after execution completed"
    )
    assert poll.tasks["run"].error == "missing result-run.json after execution completed"
    assert poll.tasks["lint"].error == "missing result-lint.json after execution completed"
    assert poll.tasks["e2e"].exit_code == 0


def test_a_platform_shutdown_keeps_the_condition_and_the_last_system_line(
    tmp_path: Path,
) -> None:
    cloud_run = FakeCloudRun()
    cloud_run.conditions = [
        {"type": "ResourcesAvailable", "state": "CONDITION_SUCCEEDED", "message": "Provisioned."},
        {
            "type": "Completed",
            "state": "CONDITION_FAILED",
            "message": "Task run-0 failed with message:\nThe container was terminated.",
        },
    ]
    cloud_run.system_log = "Billing disabled. Shutting down instance."
    backend, handle = _completed_without_results(tmp_path, cloud_run, FakeGcs(), ["run", "e2e"])

    poll = backend.poll(handle, {}, {"project": "p"})

    assert poll.failed_infrastructure
    assert poll.infra_error == (
        "missing result-run.json, result-e2e.json after execution completed; "
        "Cloud Run: Task run-0 failed with message: The container was terminated.; "
        "last system log: Billing disabled. Shutting down instance."
    )
    assert "Billing disabled" in str(poll.tasks["e2e"].error)


@pytest.mark.parametrize(
    ("condition", "told"),
    [
        ({"state": "CONDITION_SUCCEEDED", "message": "Done."}, "Cloud Run: Done."),
        ({"state": "CONDITION_FAILED", "executionReason": "CANCELLED"}, "Cloud Run: CANCELLED"),
    ],
)
def test_the_completed_condition_is_told_without_a_system_line(
    tmp_path: Path, condition: dict[str, str], told: str
) -> None:
    cloud_run = FakeCloudRun()
    cloud_run.conditions = [{"type": "Completed", **condition}]
    backend, handle = _completed_without_results(tmp_path, cloud_run, FakeGcs(), ["run"])

    poll = backend.poll(handle, {}, {"project": "p"})

    assert poll.infra_error == f"missing result-run.json after execution completed; {told}"


_EXECUTION = {
    "name": "projects/p/locations/r/jobs/j/executions/j-abc",
    "createTime": "2026-12-15T13:58:00Z",
}


def test_the_last_system_line_of_the_execution_is_read_from_cloud_logging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bodies: list[dict[str, Any]] = []
    pages: list[dict[str, Any]] = [
        {"nextPageToken": "more"},
        {"entries": [{"textPayload": "Billing disabled. Shutting down instance."}]},
    ]

    def respond(method: str, url: str, body: Any = None) -> dict[str, Any]:
        assert (method, url) == ("POST", "https://logging.googleapis.com/v2/entries:list")
        bodies.append(body)
        return pages[len(bodies) - 1]

    client = CloudRunClient(None)  # type: ignore[arg-type]
    monkeypatch.setattr(client, "_request_json", respond)

    assert client.final_system_log(_EXECUTION) == "Billing disabled. Shutting down instance."
    assert bodies[0]["resourceNames"] == ["projects/p"]
    assert bodies[0]["orderBy"] == "timestamp desc"
    assert bodies[1]["pageToken"] == "more"
    query = bodies[0]["filter"]
    assert 'resource.labels.job_name="j"' in query
    assert 'labels."run.googleapis.com/execution_name"="j-abc"' in query
    assert 'logName="projects/p/logs/run.googleapis.com%2Fvarlog%2Fsystem"' in query
    assert 'timestamp>="2026-12-15T13:58:00Z"' in query


def test_an_unreadable_log_leaves_the_reason_without_a_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(method: str, url: str, body: Any = None) -> dict[str, Any]:
        raise RuntimeError("failed (403): PERMISSION_DENIED")

    client = CloudRunClient(None)  # type: ignore[arg-type]
    monkeypatch.setattr(client, "_request_json", refuse)

    assert client.final_system_log(_EXECUTION) is None


@pytest.mark.parametrize(
    "other",
    [
        {"image": "europe-docker.pkg.dev/p/other/runner:base"},
        {"repo": "other"},
        {"service_account": "other@p.iam.gserviceaccount.com"},
        {"image_tag": "feature-login-page-blue-2"},
    ],
    ids=["image", "repo", "service_account", "long_tag"],
)
def test_targets_that_differ_in_what_the_job_holds_do_not_share_it(
    tmp_path: Path, other: dict[str, str]
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    run = FakeCloudRun()
    backend = GcpBurstBackend(gcs=FakeGcs(), cloud_run=run)  # type: ignore[arg-type]
    bundle = create_workspace_bundle(repo, tmp_path / "b")
    cfg = {"project": "p", "image_tag": "feature-login-page-blue-1"}

    for number, config in enumerate([cfg, {**cfg, **other}, cfg]):
        backend.start(
            BurstJobRequest(
                run_id=f"r-{number}",
                title="t",
                bundle=bundle,
                tasks=[TaskSpec(cmd=["pytest"], cpus=2, memory_gib=4)],
                target_config=config,
            )
        )

    first, second, again = (job["job_id"] for job in run.ensured_jobs)
    assert first != second
    assert first == again
    # Cloud Run takes job ids of fewer than 50 characters
    assert len(second) < 50


@pytest.mark.parametrize("still_creating", [False, True], ids=["ready", "reconciling"])
def test_a_job_another_run_creates_at_the_same_time_counts_as_existing(
    monkeypatch: pytest.MonkeyPatch, still_creating: bool
) -> None:
    client = CloudRunClient(None)  # type: ignore[arg-type]
    holds = {"image": "i", "resources": {"limits": {"cpu": "2", "memory": "4Gi"}}}
    job = {
        "name": "projects/p/locations/r/jobs/j",
        "template": {"template": {"serviceAccount": "s", "containers": [holds]}},
    }
    # not there at first, then what the other run has created
    seen: list[dict[str, Any] | None] = [None]
    if still_creating:
        seen.append({**job, "reconciling": True})
    seen.append(job)

    def conflict(method: str, url: str, body: Any = None) -> dict[str, Any]:
        raise CloudRunError(f"Cloud Run {method} {url} failed (409): already exists", 409)

    monkeypatch.setattr(client, "get_job", lambda *_: seen.pop(0))
    monkeypatch.setattr(client, "_request_json", conflict)
    monkeypatch.setattr("dop_burst_gcp.cloud_run.time.sleep", lambda _: None)

    ensured = client.ensure_job(
        project="p",
        region="r",
        job_id="j",
        image="i",
        cpus=2,
        memory_gib=4,
        service_account="s",
    )

    assert ensured == job
    assert not seen
