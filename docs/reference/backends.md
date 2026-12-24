# Backends

`dop-burst` ships three backend distributions under `packages/`, whose backends each implementing `BurstBackend` and passing `BACKEND_CONTRACT_CHECKS`.

`cancel` ends the command so that it writes no more, and sends its request at once: the caller of `dop-burst` kills it 10 seconds after its signal.
The `cancel` check of the contract kit lets a command that ignores `SIGTERM` write to a file and fails when the file grows after `cancel`.
The `orphan_process_cleanup` check lets a command leave two detached processes behind, one that holds `stdout` open and one that ignores `SIGTERM`, and fails when either still runs after the task.
Both checks therefore need a runner that shares the test host's filesystem, such as a local runner or a fake of a cloud one; `orphan_process_cleanup` also needs its process table.

## Google Cloud Run Jobs (`gcp`, `dop-burst-gcp`)

`dop-burst-gcp` executes tasks on Google Cloud Run Jobs Gen2 MicroVMs (3 to 8 second cold start, no Spot preemption, up to 8 vCPUs and 32 GiB RAM per task).
A task that asks for more than 8 vCPUs fails before anything is uploaded.

- **Task size:** every task of a run starts with the largest `cpus` and `memory_gib` among them, and is estimated and booked at that size.
- **Job per image:** the job name holds the tag, task size and a hash of the image, `options.repo` and service account, so targets that differ there never share a job, and runs that create the same job at the same time all go on.
- **Time limit:** the runner ends the command at the task timeout (exit `124`); the Cloud Run task timeout is 10 minutes longer so that setup and upload fit.
- **Lost results:** an execution that completes without a task's `result-<key>.json` exits `78`; the `error` names every such file, what the execution's failed conditions (or else its `Completed` condition) say, and the newest system log line of the execution, such as `Billing disabled. Shutting down instance.`
- **System log access:** that line comes from Cloud Logging and needs `roles/logging.viewer` (or another role with `logging.logEntries.list`) for the local `gcloud` account; the `error` leaves it out when the log is unreadable or does not hold the line yet.
- **Direct HTTPS transport:** uses `gcloud auth print-access-token` locally and the GCE Metadata Server inside the container with Python stdlib `urllib.request`, avoiding a 1.2 GB `gcloud` SDK installation inside runner images.
- **Bootstrap (`--setup`):** idempotently enables required GCP APIs, creates `gs://<project>-dop-burst` with lifecycle rules (`runs/` deleted after 3 days, `cache/` deleted after 30 days), creates Artifact Registry repo `dop-burst` with a keep-5 cleanup policy, creates least-privilege service account `dop-burst-runner@<project>.iam.gserviceaccount.com` (bucket-scoped `roles/storage.objectAdmin` and `roles/logging.logWriter`), and prints the `burst:` snippet for these resources, with an `allowed_origins` entry to fill in, for you to merge into your policy.
- **Image sync (`--sync-image`):** builds and pushes `europe-west3-docker.pkg.dev/<project>/<repo>/runner:<tag>` via `gcloud builds submit`, accepting `--dockerfile <path>` for project-specific runtimes such as Node and Playwright.
- **Base-tree caching:** uploads `cache/trees/<repo_id>/<base_sha>.tar.gz` once per commit and sends only the small `overlay.tar.gz` and `job.json` on subsequent runs.
- **Pricing:** bills conservatively at gross list rates (`$0.000024/vCPU-s` + `$0.0000025/GiB-s`, container time from start to completion, 60-second minimum per task) without subtracting Google Cloud's monthly Always-Free tier so the cost brake never underestimates spend.

## Spot VMs on Cloud Batch (`gcp-spot`, `dop-burst-gcp`)

`gcp-spot` runs each task as a Cloud Batch job on a Spot VM of its own, with the runner image, bucket and service account of `gcp`, up to 60 vCPUs.
A VM takes longer to start than a Cloud Run Job (boot and image pull).

- **Why Batch:** a Batch job creates its VM, runs the container, retries a preempted task and deletes the VM by itself; driving GCE Spot VMs directly would need all of that in the backend.
- **Start-up:** a Spot VM takes longer to start than a Cloud Run Job and is billed while it exists.
- **Start deadline:** a job still waiting for a VM after `start_timeout_minutes` (default `10`) is cancelled and the run exits `78`.
- **Options:** `machine_type` (default `c3d-highcpu-<cpus>`), `preempt_retries` (default `1`), `usd_per_vcpu_second` (default `0.0000075`) and `usd_per_gib_second` (default `0.000001`), besides `project`, `region`, `bucket`, `repo`, `image_tag` and `prepare_cmd`.
- **Preemption:** a preempted task is started again `preempt_retries` times; when the last attempt is preempted too, the run exits `78` with the reason, never with the command's exit code.
- **Pricing:** the run duration plus 90 seconds of boot, 60 seconds at least, for every task's VM.
- **Permissions:** the project needs the Batch and Compute APIs; the runner account needs `roles/batch.agentReporter`, `roles/artifactregistry.reader` on the image repository and `roles/logging.logWriter` (`--setup` grants them).

## RWX Cloud (`rwx`, `dop-burst-rwx`)

`dop-burst-rwx` wraps the `rwx` CLI (`v3.38+`) with every operational safeguard learned from production runs:

- **Signals:** `rwx run` and `rwx cancel` run in a session of their own, so a signal to the caller's process group leaves them to report the `RunID` and to send the cancel; `cancel` waits 8 seconds for `rwx cancel` and leaves a slower one running.
- **No `--wait`:** launches via `rwx run <def> ... --json`, persists `RunID`/`RunURL` immediately, polls `rwx results --task <key> --json`, and reads verdicts from downloaded `.tar` artifacts (`run.json`) so red tests (`1`) never collapse with infrastructure failures (`78`).
- **Compute-Optimized sizing:** fits requested CPUs to valid RWX sizes (`2, 4, 8, 16, 32, 64`), caps `e2e` tasks at `8` vCPUs, requests `cpus` without `memory` (`$0.000062/vCPU-s`), enforces RWX's 60-second minimum bill per task, and floors task timeouts at 10 minutes.
- **Definition estimate:** for `--definition`, the estimate, the runs in flight and the ledger count every task in the file, `call:` packages included, at the size of its `runner` or `defaults.runner` key (2 vCPUs and 8 GiB without either), priced at the cheapest tier that fits.
  `parallel` and embedded runs (`${{ run.dir }}/<file>`) are multiplied out, with `${{ init.* }}` read from `--init` or `on.cli.init`; a dynamic `parallel` counts as its `tasks-limit`, else 16.
  A runner size from another expression, a GPU runner, dynamic tasks and a generated embedded definition cannot be estimated, so the run stays local and the route line says why.
- **Target definition estimate:** without `--definition`, each task is estimated at the `cpus` asked for, fitted to an RWX size.
- **Time limit:** the wrapper ends the command with `timeout` at the task timeout (exit `124`), and the RWX task timeout is 10 minutes longer so that artifacts are kept.
- **Fail-closed billing (`read_billed_cost`):** queries `rwx billing usage --json` across month boundaries when the 7-day window spans two months and rejects the target fail-closed on any CLI error, timeout, or non-finite `CostInDollars`.
- **Workspace and shell traps:** keeps temporary definitions inside `<repo>/.rwx/` (avoiding the 5 MiB `--dir .` upload cap) and removes them in `finally`, defaults `commit-sha` to `${{ event.git.sha }}` so unpushed commits ride in RWX's patch, runs `git add -A` before the body so `git ls-files` sees renamed files, excludes `.rwx` from `tree.txt`, runs `unset CI`, and uses process substitution `> >(tee -a ...)` instead of `| tee` so orphaned children cannot deadlock the task.
- **Clone URL:** without a definition file (`options.definition`, default `.rwx/ci.yml`), the generated definition clones `https://<host>/<path>`, built from `options.repository` or else the `origin` remote with any user name and token left out.
  A missing remote, a local path, or a URL that cannot be read without doubt exits `78` before anything is launched.
- **Custom definitions:** `--definition <path>` with repeatable `--init k=v` wraps every task's `run:` script in a single-quoted heredoc (`<<'DOP_BURST_RWX_SCRIPT_END'`) with `DOP_BURST_MARK` cleanup, timeout, 30-second watchdog, and cost brake.

## Isolated local directory (`isolated`, `dop-burst-local`)

`dop-burst-local` unpacks the workspace bundle into a fresh temporary directory outside the repository and runs the standard `wrapper.py` script in a subprocess.
`cancel` signals the wrapper, which ends the command and every marked process before it exits.
It incurs `$0.00` cost and serves as the reference implementation for `BACKEND_CONTRACT_CHECKS` and local dry runs without cloud access.
