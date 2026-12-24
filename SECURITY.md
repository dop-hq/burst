# Security Policy

`dop-burst` executes shell commands locally and on configured remote backends (`gcp`, `rwx`, `isolated`, or third-party plugins) over a repository's working tree.

## Current isolation and limitations

By design ([ADR-0001](docs/adr/0001-architecture.md), B4), `dop-burst` is opt-in and bursts only to targets configured in your local `policy.yaml`.

Here is what `dop-burst` isolates today and what it does **not** isolate:

- **Arbitrary command execution:** Commands passed to `dop-burst` (including test suites written by coding agents) execute arbitrary code inside the chosen target environment. Run untrusted repositories inside an OS sandbox or disposable remote container.
- **Workspace bundle scope:** `dop-burst` packages tracked files and non-ignored untracked files (excluding `.rwx/`). Secret files that are not listed in `.gitignore` would be included in a remote bundle. Use `allowed_origins` on every cloud target so unrelated or throwaway repositories never upload code or trigger billing.
- **GCP backend (`dop-burst-gcp`):** Local `gcloud` credentials remain on the host. Cloud Run Jobs containers run under a dedicated least-privilege service account (`dop-burst-runner@<project>.iam.gserviceaccount.com`) with bucket-scoped `roles/storage.objectAdmin` on the burst bucket and `roles/logging.logWriter` only, zero GitHub tokens in the container, and a 3-day GCS lifecycle deletion rule on `runs/`.
- **RWX backend (`dop-burst-rwx`):** Relies on the local `rwx` CLI token and RWX's own patch upload and GitHub App access. Configure `allowed_origins` and fail-closed `day_usd`/`week_usd`/`month_usd` limits in `policy.yaml`.
- **Isolated local backend (`dop-burst-local`):** Unpacks the workspace into a fresh temporary directory outside the repository. This isolates the working tree for contract testing, not the host filesystem or network; pair with an OS sandbox (`bwrap` or container) when confining untrusted code locally.
- **`--env` values are not secret:** they appear in the local process list (of `dop-burst`, and of `rwx run` on RWX), in the run parameters RWX keeps, in `job.json` in the GCP burst bucket, and in the `isolated` backend's `spec.json`; see [the CLI reference](docs/reference/cli.md#where-env-values-become-visible).
- **Credentials in `origin`:** the RWX definition and `allowed_origins` messages name the repository without the user part of the `origin` URL; a definition file of your own is uploaded as you wrote it.
- **Tar extraction safety:** Bundle and artifact extraction validates archive members against path traversal and escaping symlinks before writing to disk.

## Reporting a vulnerability

Report security vulnerabilities privately through **GitHub's private vulnerability reporting** on this repository (`Security` -> `Advisories` -> `Report a vulnerability`).

**Do not** open a public issue, pull request, or discussion for a security vulnerability.

Include as much of the following as you can:

- The affected version or commit SHA
- Steps to reproduce or a minimal proof of concept
- The impact and affected backend or policy configuration
- Any suggested fix or mitigation

We will acknowledge your report and coordinate a fix and disclosure before making details public.
