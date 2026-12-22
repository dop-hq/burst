# Backends

`dop-burst` ships three backend distributions under `packages/`, each implementing `BurstBackend` and passing `BACKEND_CONTRACT_CHECKS`.

## Google Cloud Run Jobs (`gcp`, `dop-burst-gcp`)

`dop-burst-gcp` executes tasks on Google Cloud Run Jobs Gen2 MicroVMs (3 to 8 second cold start, no Spot preemption, up to 8 vCPUs and 32 GiB RAM per task).
A task that asks for more than 8 vCPUs fails before anything is uploaded.

- **Direct HTTPS transport:** uses `gcloud auth print-access-token` locally and the GCE Metadata Server inside the container with Python stdlib `urllib.request`, avoiding a 1.2 GB `gcloud` SDK installation inside runner images.
- **Bootstrap (`--setup`):** idempotently enables required GCP APIs, creates `gs://<project>-dop-burst` with lifecycle rules (`runs/` deleted after 3 days, `cache/` deleted after 30 days), creates Artifact Registry repo `dop-burst` with a keep-5 cleanup policy, creates least-privilege service account `dop-burst-runner@<project>.iam.gserviceaccount.com` (bucket-scoped `roles/storage.objectAdmin` and `roles/logging.logWriter`), and writes `~/.config/dop/policy.yaml` when absent.
- **Image sync (`--sync-image`):** builds and pushes `europe-west3-docker.pkg.dev/<project>/<repo>/runner:<tag>` via `gcloud builds submit`, accepting `--dockerfile <path>` for project-specific runtimes such as Node and Playwright.
- **Base-tree caching:** uploads `cache/trees/<repo_id>/<base_sha>.tar.gz` once per commit and sends only the small `overlay.tar.gz` and `job.json` on subsequent runs.
- **Pricing:** bills conservatively at gross list rates (`$0.000024/vCPU-s` + `$0.0000025/GiB-s`, container time from start to completion, 60-second minimum per task) without subtracting Google Cloud's monthly Always-Free tier so the cost brake never underestimates spend.

## RWX Cloud (`rwx`, `dop-burst-rwx`)

`dop-burst-rwx` wraps the `rwx` CLI (`v3.38+`) with every operational safeguard learned from production runs:

- **No `--wait`:** launches via `rwx run <def> ... --json`, persists `RunID`/`RunURL` immediately, polls `rwx results --task <key> --json`, and reads verdicts from downloaded `.tar` artifacts (`run.json`) so red tests (`1`) never collapse with infrastructure failures (`78`).
- **Compute-Optimized sizing:** fits requested CPUs to valid RWX sizes (`2, 4, 8, 16, 32, 64`), caps `e2e` tasks at `8` vCPUs, requests `cpus` without `memory` (`$0.000062/vCPU-s`), enforces RWX's 60-second minimum bill per task, and floors task timeouts at 10 minutes.
- **Fail-closed billing (`read_billed_cost`):** queries `rwx billing usage --json` across month boundaries when the 7-day window spans two months and rejects the target fail-closed on any CLI error, timeout, or non-finite `CostInDollars`.
- **Workspace and shell traps:** keeps temporary definitions inside `<repo>/.rwx/` (avoiding the 5 MiB `--dir .` upload cap) and removes them in `finally`, defaults `commit-sha` to `${{ event.git.sha }}` so unpushed commits ride in RWX's patch, runs `git add -A` before the body so `git ls-files` sees renamed files, excludes `.rwx` from `tree.txt`, runs `unset CI`, and uses process substitution `> >(tee -a ...)` instead of `| tee` so orphaned children cannot deadlock the task.
- **Custom definitions:** `--definition <path>` with repeatable `--init k=v` wraps every task's `run:` script in a single-quoted heredoc (`<<'DOP_BURST_RWX_SCRIPT_END'`) with `DOP_BURST_MARK` cleanup, timeout, 30-second watchdog, and cost brake.

## Isolated local directory (`isolated`, `dop-burst-local`)

`dop-burst-local` unpacks the workspace bundle into a fresh temporary directory outside the repository and runs the standard `wrapper.py` script in a subprocess.
It incurs `$0.00` cost and serves as the reference implementation for `BACKEND_CONTRACT_CHECKS` and local dry runs without cloud access.
