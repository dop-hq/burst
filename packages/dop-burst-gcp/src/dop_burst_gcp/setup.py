"""Idempotent Google Cloud bootstrap for dop-burst-gcp."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

REQUIRED_APIS = (
    "run.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "logging.googleapis.com",
    "batch.googleapis.com",
    "compute.googleapis.com",
)

BUCKET_LIFECYCLE = {
    "rule": [
        {
            "action": {"type": "Delete"},
            "condition": {"age": 3, "matchesPrefix": ["runs/"]},
        },
        {
            "action": {"type": "Delete"},
            "condition": {"age": 30, "matchesPrefix": ["cache/"]},
        },
    ]
}

AR_CLEANUP_POLICIES = [
    {
        "name": "delete-untagged-old",
        "action": {"type": "Delete"},
        "condition": {"tagState": "UNTAGGED", "olderThan": "604800s"},
    },
    {
        "name": "keep-recent-tagged",
        "action": {"type": "Keep"},
        "mostRecentVersions": {"keepCount": 5},
    },
]

RUNNER_SA_NAME = "dop-burst-runner"


def runner_service_account_email(project: str) -> str:
    return f"{RUNNER_SA_NAME}@{project}.iam.gserviceaccount.com"


def _run_gcloud(args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["gcloud", *args, "--quiet"],
        capture_output=True,
        text=True,
        check=False,
    )
    if check and proc.returncode != 0:
        msg = proc.stderr.strip() or proc.stdout.strip()
        raise RuntimeError(f"gcloud {' '.join(args)} failed ({proc.returncode}): {msg}")
    return proc


def setup_gcp(
    *,
    project: str,
    region: str = "europe-west3",
    bucket: str | None = None,
    repo: str = "dop-burst",
    policy_path: Path | None = None,
) -> dict[str, str]:
    """Idempotently provision GCS bucket, Artifact Registry repo, least-privilege SA, and policy."""
    bucket_name = bucket or f"{project}-dop-burst"
    sa_email = runner_service_account_email(project)

    sys.stderr.write(f"setup: checking required APIs in {project}...\n")
    enabled_proc = _run_gcloud(
        ["services", "list", "--enabled", f"--project={project}", "--format=value(config.name)"]
    )
    enabled = set(enabled_proc.stdout.splitlines())
    missing_apis = [api for api in REQUIRED_APIS if api not in enabled]
    if missing_apis:
        sys.stderr.write(f"setup: enabling APIs: {', '.join(missing_apis)}\n")
        _run_gcloud(["services", "enable", *missing_apis, f"--project={project}"])

    sys.stderr.write(f"setup: ensuring GCS bucket gs://{bucket_name} in {region}...\n")
    has_bucket = _run_gcloud(
        ["storage", "buckets", "describe", f"gs://{bucket_name}", f"--project={project}"],
        check=False,
    )
    if has_bucket.returncode != 0:
        _run_gcloud(
            [
                "storage",
                "buckets",
                "create",
                f"gs://{bucket_name}",
                f"--project={project}",
                f"--location={region}",
                "--uniform-bucket-level-access",
            ]
        )

    with tempfile.TemporaryDirectory(prefix="dop-burst-setup-") as tmpdir:
        lc_file = Path(tmpdir) / "lifecycle.json"
        lc_file.write_text(json.dumps(BUCKET_LIFECYCLE, indent=2), encoding="utf-8")
        _run_gcloud(
            [
                "storage",
                "buckets",
                "update",
                f"gs://{bucket_name}",
                f"--lifecycle-file={lc_file}",
                f"--project={project}",
            ]
        )

        sys.stderr.write(f"setup: ensuring Artifact Registry repo {repo} in {region}...\n")
        has_repo = _run_gcloud(
            [
                "artifacts",
                "repositories",
                "describe",
                repo,
                f"--location={region}",
                f"--project={project}",
            ],
            check=False,
        )
        if has_repo.returncode != 0:
            _run_gcloud(
                [
                    "artifacts",
                    "repositories",
                    "create",
                    repo,
                    "--repository-format=docker",
                    f"--location={region}",
                    f"--project={project}",
                    "--description=dop-burst runner images",
                ]
            )
        cp_file = Path(tmpdir) / "cleanup.json"
        cp_file.write_text(json.dumps(AR_CLEANUP_POLICIES, indent=2), encoding="utf-8")
        _run_gcloud(
            [
                "artifacts",
                "repositories",
                "set-cleanup-policies",
                repo,
                f"--location={region}",
                f"--project={project}",
                f"--policy={cp_file}",
            ]
        )

    sys.stderr.write(f"setup: ensuring least-privilege service account {sa_email}...\n")
    has_sa = _run_gcloud(
        ["iam", "service-accounts", "describe", sa_email, f"--project={project}"],
        check=False,
    )
    if has_sa.returncode != 0:
        _run_gcloud(
            [
                "iam",
                "service-accounts",
                "create",
                RUNNER_SA_NAME,
                f"--project={project}",
                "--display-name=dop-burst Cloud Run runner",
            ]
        )

    _run_gcloud(
        [
            "storage",
            "buckets",
            "add-iam-policy-binding",
            f"gs://{bucket_name}",
            f"--member=serviceAccount:{sa_email}",
            "--role=roles/storage.objectAdmin",
            f"--project={project}",
        ]
    )
    _run_gcloud(
        [
            "projects",
            "add-iam-policy-binding",
            project,
            f"--member=serviceAccount:{sa_email}",
            "--role=roles/logging.logWriter",
            "--condition=None",
        ]
    )

    # Spot runs: the VM's own account reports to Batch and pulls the image of this one repo
    _run_gcloud(
        [
            "projects",
            "add-iam-policy-binding",
            project,
            f"--member=serviceAccount:{sa_email}",
            "--role=roles/batch.agentReporter",
            "--condition=None",
        ]
    )
    _run_gcloud(
        [
            "artifacts",
            "repositories",
            "add-iam-policy-binding",
            repo,
            f"--location={region}",
            f"--project={project}",
            f"--member=serviceAccount:{sa_email}",
            "--role=roles/artifactregistry.reader",
        ]
    )

    target_policy_path = policy_path or (Path.home() / ".config" / "dop" / "policy.yaml")
    if not target_policy_path.is_file():
        target_policy_path.parent.mkdir(parents=True, exist_ok=True)
        default_yaml = (
            "burst:\n"
            "  under_minutes: 3.0\n"
            "  local_workers: 5\n"
            "  default_route: default\n"
            "  targets:\n"
            "    gcp-ultra:\n"
            "      backend: gcp\n"
            "      cpus: 4\n"
            "      memory_gib: 8\n"
            "      timeout_minutes: 30\n"
            "      limits:\n"
            "        day_usd: 3.0\n"
            "        week_usd: 10.0\n"
            "        month_usd: 35.0\n"
            "      options:\n"
            f"        project: {project}\n"
            f"        region: {region}\n"
            f"        bucket: {bucket_name}\n"
            f"        repo: {repo}\n"
            "        image_tag: base\n"
            "  routes:\n"
            "    default:\n"
            "      mode: when-busy\n"
            "      prefer: [gcp-ultra]\n"
        )
        target_policy_path.write_text(default_yaml, encoding="utf-8")
        sys.stderr.write(f"setup: wrote default policy to {target_policy_path}\n")

    sys.stderr.write(
        f"setup: ready (project={project}, region={region}, "
        f"bucket=gs://{bucket_name}, sa={sa_email})\n"
    )
    return {
        "project": project,
        "region": region,
        "bucket": bucket_name,
        "repo": repo,
        "service_account": sa_email,
    }
