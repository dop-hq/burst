"""Runner base image builder and pure-stdlib Cloud Run container entrypoint."""

from __future__ import annotations

import shutil
import subprocess
import tempfile
from collections.abc import Sequence
from pathlib import Path

from dop_burst.plugin import build_wrapper_script

DEFAULT_DOCKERFILE = """FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \\
    git ca-certificates procps curl \\
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

WORKDIR /opt/dop-burst
COPY wrapper_lib.py /opt/dop-burst/wrapper_lib.py
COPY container_entry.py /opt/dop-burst/container_entry.py

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python3", "/opt/dop-burst/container_entry.py"]
"""

CONTAINER_ENTRY_PY = '''#!/usr/bin/env python3
"""Cloud Run Jobs container entrypoint for dop-burst (Python 3 stdlib only)."""
from __future__ import annotations

import json
import os
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import wrapper_lib

METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/"
    "service-accounts/default/token"
)
STORAGE_BASE = "https://storage.googleapis.com"


class MetadataTokenProvider:
    def __init__(self) -> None:
        self._token: str | None = None
        self._expires_at: float = 0.0

    def get(self) -> str:
        now = time.monotonic()
        if self._token is not None and now < self._expires_at:
            return self._token
        req = urllib.request.Request(
            METADATA_TOKEN_URL,
            headers={"Metadata-Flavor": "Google"},
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        self._token = str(data["access_token"])
        ttl = float(data.get("expires_in", 300))
        self._expires_at = now + max(30.0, ttl - 60.0)
        return self._token


def gcs_download(tokens: MetadataTokenProvider, bucket: str, key: str, dest: Path) -> None:
    encoded = urllib.parse.quote(key, safe="")
    url = f"{STORAGE_BASE}/storage/v1/b/{bucket}/o/{encoded}?alt=media"
    req = urllib.request.Request(
        url,
        headers={"Authorization": f"Bearer {tokens.get()}"},
        method="GET",
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(req, timeout=120.0) as resp:
        dest.write_bytes(resp.read())


def gcs_upload_bytes(
    tokens: MetadataTokenProvider,
    bucket: str,
    key: str,
    data: bytes,
    content_type: str = "application/octet-stream",
) -> None:
    encoded = urllib.parse.quote(key, safe="")
    url = f"{STORAGE_BASE}/upload/storage/v1/b/{bucket}/o?uploadType=media&name={encoded}"
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {tokens.get()}",
            "Content-Type": content_type,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120.0):
        return


def pack_artifacts(artifacts_dir: Path, dest_tar: Path) -> None:
    with tarfile.open(dest_tar, "w:gz") as tar:
        for item in sorted(artifacts_dir.rglob("*")):
            if item.is_file() or item.is_symlink():
                tar.add(item, arcname=str(item.relative_to(artifacts_dir)), recursive=False)


def main() -> int:
    bucket = os.environ["DOP_BURST_BUCKET"]
    run_id = os.environ["DOP_BURST_RUN_ID"]
    task_idx = int(os.environ.get("CLOUD_RUN_TASK_INDEX", "0"))
    tokens = MetadataTokenProvider()

    base_tmp = Path("/tmp/dop-burst")
    input_dir = base_tmp / "input"
    work_dir = base_tmp / "work"
    art_dir = base_tmp / "artifacts"
    input_dir.mkdir(parents=True, exist_ok=True)
    work_dir.mkdir(parents=True, exist_ok=True)
    art_dir.mkdir(parents=True, exist_ok=True)

    job_json_path = input_dir / "job.json"
    gcs_download(tokens, bucket, f"runs/{run_id}/input/job.json", job_json_path)
    job = json.loads(job_json_path.read_text(encoding="utf-8"))

    tasks = job["tasks"]
    if task_idx >= len(tasks):
        print(f"dop-burst: task index {task_idx} out of range ({len(tasks)})", file=sys.stderr)
        return 78
    task = tasks[task_idx]
    task_key = str(task.get("key", f"task-{task_idx}"))

    base_archive: Path | None = None
    base_obj = job.get("base_object")
    if base_obj:
        base_archive = input_dir / "base.tar.gz"
        gcs_download(tokens, bucket, str(base_obj), base_archive)

    overlay_archive = input_dir / "overlay.tar.gz"
    gcs_download(tokens, bucket, str(job["overlay_object"]), overlay_archive)

    live_key = f"runs/{run_id}/live/{task_key}.log"
    art_tar_key = f"runs/{run_id}/artifacts/{task_key}.tar.gz"
    result_key = f"runs/{run_id}/artifacts/result-{task_key}.json"

    def flush_log(log_path: Path) -> None:
        if log_path.is_file():
            gcs_upload_bytes(tokens, bucket, live_key, log_path.read_bytes(), "text/plain")

    exit_code = 78
    result_payload: dict[str, object] = {
        "key": task_key,
        "exit_code": 78,
        "duration_seconds": 0.0,
        "tree": None,
        "error": None,
    }
    try:
        actual_tree = wrapper_lib.unpack_workspace(
            work_dir=work_dir,
            artifacts_dir=art_dir,
            base_archive=base_archive,
            overlay_archive=overlay_archive,
            deleted_paths=list(job.get("deleted_paths", [])),
            expected_tree=str(job.get("expected_tree", "")),
        )
        prepare_cmd = job.get("prepare_cmd")
        if isinstance(prepare_cmd, list) and prepare_cmd:
            wrapper_lib.run_prepare_cmd(
                [str(part) for part in prepare_cmd],
                cwd=work_dir,
                extra_env=dict(task.get("env", {})),
            )
        meta = wrapper_lib.run_task(
            cmd=list(task["cmd"]),
            cwd=work_dir,
            artifacts_dir=art_dir,
            timeout_seconds=int(task.get("timeout_seconds", 1800)),
            extra_env=dict(task.get("env", {})),
            tree_hash=actual_tree,
            run_id=run_id,
            on_flush=flush_log,
        )
        exit_code = int(meta["exit_code"])
        result_payload = {
            "key": task_key,
            "exit_code": exit_code,
            "duration_seconds": float(meta["duration_seconds"]),
            "tree": actual_tree,
            "leftover_processes": meta.get("leftover_processes", []),
        }
    except Exception as exc:
        result_payload["error"] = str(exc)
        print(f"dop-burst container error: {exc}", file=sys.stderr)
        exit_code = 78
    finally:
        try:
            flush_log(art_dir / "log.txt")
        except Exception as exc:
            print(f"dop-burst: final log upload failed: {exc}", file=sys.stderr)
        try:
            tar_path = base_tmp / f"artifacts-{task_key}.tar.gz"
            pack_artifacts(art_dir, tar_path)
            gcs_upload_bytes(tokens, bucket, art_tar_key, tar_path.read_bytes(), "application/gzip")
        except Exception as exc:
            print(f"dop-burst: artifact upload failed: {exc}", file=sys.stderr)
        try:
            gcs_upload_bytes(
                tokens,
                bucket,
                result_key,
                (json.dumps(result_payload, indent=2) + "\\n").encode("utf-8"),
                "application/json",
            )
        except Exception as exc:
            print(f"dop-burst: result upload failed: {exc}", file=sys.stderr)

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
'''


def image_uri_for(project: str, region: str, repo: str = "dop-burst", tag: str = "base") -> str:
    return f"{region}-docker.pkg.dev/{project}/{repo}/runner:{tag}"


def _copy_image_includes(
    context_dir: Path,
    dest_root: Path,
    patterns: Sequence[str],
) -> None:
    """Copy files matching relative globs in `patterns` from `context_dir` into `dest_root`."""
    resolved_base = context_dir.resolve()
    for pattern in patterns:
        files = [match for match in sorted(resolved_base.glob(pattern)) if match.is_file()]
        if not files:
            raise ValueError(f"image_includes pattern '{pattern}' matches no file in {context_dir}")
        for match in files:
            rel = match.resolve().relative_to(resolved_base)
            target = dest_root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(match, target)


def build_and_push_image(
    *,
    project: str,
    region: str,
    repo: str = "dop-burst",
    tag: str = "base",
    dockerfile: Path | None = None,
    context_dir: Path | None = None,
    image_includes: Sequence[str] | None = None,
) -> str:
    """Build and push the runner image to Artifact Registry via `gcloud builds submit`."""
    image_uri = image_uri_for(project, region, repo, tag)
    with tempfile.TemporaryDirectory(prefix="dop-burst-img-") as tmpdir:
        ctx = Path(tmpdir)
        (ctx / "wrapper_lib.py").write_text(build_wrapper_script(), encoding="utf-8")
        (ctx / "container_entry.py").write_text(CONTAINER_ENTRY_PY, encoding="utf-8")
        if context_dir is not None and image_includes:
            repo_ctx = ctx / "repo_ctx"
            repo_ctx.mkdir(parents=True, exist_ok=True)
            _copy_image_includes(context_dir, repo_ctx, image_includes)
        if dockerfile is not None:
            (ctx / "Dockerfile").write_text(
                dockerfile.read_text(encoding="utf-8"), encoding="utf-8"
            )
        else:
            (ctx / "Dockerfile").write_text(DEFAULT_DOCKERFILE, encoding="utf-8")

        proc = subprocess.run(
            [
                "gcloud",
                "builds",
                "submit",
                str(ctx),
                f"--project={project}",
                f"--region={region}",
                f"--tag={image_uri}",
                "--quiet",
            ],
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"gcloud builds submit failed with exit code {proc.returncode}")
    return image_uri
