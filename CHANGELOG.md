# Changelog

Release notes for `dop-burst` are generated from commit messages (see [CONTRIBUTING.md](CONTRIBUTING.md#commit-form) for the commit format and [AGENTS.md](AGENTS.md) for the present-tense rule).

During `0.x`, minor versions may break the `burst:` policy schema, cache layout, or the provisional plugin API (`dop_burst.plugin`); every such change is noted here alongside migration guidance.

## [Unreleased]

### Added

- `BurstBackend.estimate_cost_usd` gets `cwd` and, for a `--definition` run, `custom_definition` and `definition_init` in its target options, and may raise to skip the target; `handle.meta["cpus"]` and `handle.meta["memory_gib"]` set the size the ledger records (`CONTRACT_VERSION = "1.5"`; a backend built against `1.5` needs a core at `1.5`).
- `https_clone_url` in `dop_burst.plugin` rewrites a git remote as an HTTPS URL without user name or token (`CONTRACT_VERSION = "1.4"`; a backend built against `1.4` needs a core at `1.4`).
- A local command reads the number of worker slots granted to its run from `DOP_BURST_WORKERS`.
- `BurstPoll.poll_error` reports a poll that could not read the provider; `RUN_RESERVE_SECONDS`, `SETUP_RESERVE_SECONDS` and `handle.meta["reserve_seconds"]` bound a run (`CONTRACT_VERSION = "1.3"`; a backend built against `1.3` needs a core at `1.3`).
- The run history records the source tree, the machine size, the command time on the runner and the last progress report of a remote run.

### Changed

- **Breaking:** the exit line reads `burst: exit=<code> run=<run id> (body ended, …)`, only the line with the run's own id counts, and `parse_exit_line` takes that id as a second argument (`CONTRACT_VERSION = "1.3"`). An adapter's wrapper writes `BurstJobRequest.run_id` into the line. Rebuild `gcp` and `gcp-spot` runner images with `--sync-image`; an older image prints a line that counts for nothing, so its watchdog stays idle.
- A remote run writes its live log into its run directory and copies the artifacts to `--artifacts-out` when it ends.
- `CONTRACT_VERSION` `1.3` also covers cancellation: `cancel` of a backend has to stop the command and send its request at once, and the `cancel` contract check fails a command that still writes afterwards. An adapter whose runner is not on the test host's filesystem cannot run that check.
- **Breaking:** an unknown `--target`, `--route`, `default_route` or `prefer` entry exits `2` instead of running locally or on any target. Define the name in `policy.yaml` or drop it from the call. The route `default` needs no entry.
- **Breaking:** a spend limit is a finite number; replace `.inf` in `policy.yaml` with an amount.
- The content key of a remote run covers its directory, the target's backend, `prepare_cmd`, `options`, the files under `.rwx` and the file `options.definition` names, so results cached by an earlier version are not reused.
- The duration history of a call with `--extra-task` is kept apart from that of the command alone.
- **Breaking:** a failure of `dop-burst` itself no longer exits `1`: a broken policy exits `2` with a one-line message, any other error exits `78`, a command that is not found exits `127` and one that cannot be executed `126`. A gate that expects `1` from these reads the new codes instead. Rebuild `gcp` and `gcp-spot` runner images with `--sync-image` to get `126` and `127` there.
- The `orphan_process_cleanup` contract check counts the processes the command left behind and fails when one still runs; its runner shares the test host's filesystem and process table.

### Fixed

- A `gcp` run no longer starts with the image or service account of another target: the Cloud Run job name ends in a hash of image, `repo` and service account. Jobs under the earlier names stay in the project unused and can be deleted.
- Two `gcp` runs that create the same job at the same time both go on instead of one exiting `78` on HTTP 409.
- A run with `--workers` above `1` and no `--min-workers` reserves slots too, so a stream of small runs no longer holds it back until exit `76`.
- Parallel runs that together exceed a limit no longer all start remotely: the cost brake checks and registers a run under one lock.
- A run that loses the free slot it saw decides its route once more instead of only waiting.
- A split run on `gcp` is estimated at the largest task size, which every task starts with, and a `--definition` run on RWX at the tasks and runner sizes of its file.
- A run ends when its command ends, also while a process left behind holds `stdout` open: a local run releases its slots 2 seconds later, and the wrapper prints the exit line before it waits for more output. Rebuild `gcp` and `gcp-spot` runner images with `--sync-image` to apply this there.
- A token in the `origin` URL stays out of the RWX definition and of the `allowed_origins` rejection message.
- **Breaking:** RWX without a definition file exits `78` when neither `options.repository` nor `origin` names a network remote, instead of cloning a placeholder repository.
- `--setup` writes no policy file, so it cannot hide the one in force; it prints the snippet to merge. `--setup` and `--sync-image` without a target say what is missing.
- A waiting large run no longer loses its slot reservation when another run reads its wait note while it is rewritten.
- `execute_burst` puts the caller's `SIGINT`, `SIGTERM` and `SIGHUP` handlers back however it ends, also when a remote run fails before it starts.
- A cancelled local run also ends the children that left the process group of its command, such as detached sessions and the command of a nested run, before its slots are free.
- A `gcp` run whose execution ends without task results names every missing `result-<key>.json`, the Cloud Run condition message and the last system log line, instead of only the last missing file.
- A run routed to the local machine executes every `--extra-task` and judges all of them. A task key that is taken, and `--extra-task` with `--definition`, exit `2`. `--env` reaches extra tasks too.
- A command started in a subdirectory runs in that directory on remote targets as it does locally; the runner needs a POSIX `sh` and no image rebuild.
- An unreadable `policy-state.json` keeps runs local and says so, instead of dropping its overrides, and `nan` or `inf` is refused as a limit from `--set-override` and the spend variables.
- A remote run without `--definition` whose `tree.txt` is missing or empty exits `78` instead of passing unchecked, and the tree of every task is checked.
- Files an earlier run left in `--artifacts-out` no longer reach the verdict, and the same call with the same `--artifacts-out` no longer exits `78`.
- An unreadable line in `cost.jsonl` is skipped with a warning instead of ending the run.
- The `isolated` backend exits `78` when its runner fails or is killed, instead of passing that off as the command's verdict.
- `--definition` with several green tasks exits `0`, the watchdog works for several tasks on RWX, and an exit line split across two polls or printed after output without a final newline is found.
- A remote run ends with `78` after 10 unreadable polls in a row, or 30 minutes past its task timeout, instead of polling forever.
- A command that exceeds its limit ends with `124` and keeps its artifacts on Cloud Run and RWX.
- A closed `stdout` or `stderr` no longer blocks a local run or abandons a remote one.
- `Ctrl-C`, `SIGTERM`, `SIGHUP` and `--cancel` end the whole process group of a local run with exit `79` and a history entry before its slots are free; a signal while waiting for a slot exits `79` instead of `76`.
- Every ending of a started remote run books its cost and closes its record: cancelled, lost and tree mismatch included. A lost execution is cancelled, and the same call starts a new one.
- A signal during `start` cancels the execution it launches, and a hanging poll or download no longer delays the remote cancel.
- Cancel on `isolated` ends the command, not only the wrapper around it. On RWX, `rwx run` and `rwx cancel` survive a signal to the caller's process group. Run `--sync-image` to put the new wrapper into a GCP runner image.
- The `dop flow` recipe calls `exec dop-burst`, so the caller signals `dop-burst` itself.
- A remote run that is cancelled or ends in a tree mismatch is booked in the cost ledger, so it counts against the limits.
- A progress line of up to 32,000 characters is read, so a run that names several red tests keeps its live entry current. A longer one is dropped and never lands in the log.
- A task beside another on RWX reports its progress: its `burst: progress=` lines keep their form where the log prefixes lines with the task key. `PROGRESS_PREFIX` is part of `dop_burst.plugin`.
- A remote run with a `--label` is titled `<label> · <branch> @ <sha>` instead of by the head of its command.
- The exit-line watchdog no longer cancels a run with several tasks 30 seconds after its first task ends, and a run without a verdict names the task and the reason as `error`. `dop-burst-local` exits `78` when unpacking or `prepare_cmd` fails before the command starts.

### Added

- A `gcp-spot` backend runs each task as a Cloud Batch job on a Spot VM, up to 60 vCPUs, with the Cloud Run runner image; a preempted task is retried once and otherwise exits `78`. `--setup` enables the Batch and Compute APIs and grants the runner account what a VM needs.
- `burst.split` sets the share of remote runs per target; without it the `prefer` order decides alone.
- `--status --watch` streams JSON snapshots on change, commands report progress with `burst: progress=<json>` lines (kept per task for a run with several), runs carry a `group`, and `--set-profile <name> --for <minutes>` returns to the default profile by itself.
- `dop-burst-gcp` bills container lifetime with a 60-second minimum per task, links runs to the `logUri` Cloud Run names, rejects more than 8 vCPUs before uploading, and fails `--sync-image` when an `image_includes` pattern matches no file.
- Remote runs appear in `--status` from bundling on with a `phase` (`bundling`, `launching`, `starting`), and a launch or polling failure exits `78` and keeps its reason as `error` in `runs-history.jsonl`, `--status --history --json`, and `--detail`. A run kept local by `--local` reports `caller asked for local`.
- Named `burst.profiles`, runtime dial state (`~/.cache/dop/burst/policy-state.json`), `--profile`, `--policy-show`, `--set-profile`, `--next-profile`, `--set-override`, `--unset-override`, `--reset-policy`, and `DOP_BURST_PROFILE` / `DOP_BURST_CPUS` overrides.
- Multi-unit `flock` local worker slot queue (`--workers`, `--min-workers`, `--wait-timeout-min`, `--ignore-slots`, `SLOT_WAIT_EXIT = 76`) with large-run reservation, backfill, and rolling 10-run file-scaled duration expectations (`--files-count`).
- Operator cancellation (`79`) with `.cancel` marks for waiting local, running local, and running remote runs (`--cancel` by `run_id`, `execution_id`, or `pid`, plus `--cancel-branch` and `--reason`), and push-to-remote (`--remote [--force]`).
- Persistent run logs, finished run history (`runs-history.jsonl`), `--status --history --json`, `--detail <id>`, finished remote content-key reuse (`--fresh`), `--prune [--days N]`, `prepare_cmd` after workspace tree verification, `image_includes` for custom GCP runner Dockerfiles, and `run.json` / `DOP_EXEC_META_FILE` merge preservation (`CONTRACT_VERSION = "1.2"`).

- Core `dop-burst` workspace package (`0.1.0`) with `BurstBackend` protocol (`CONTRACT_VERSION = "1.1"`), single public plugin surface (`dop_burst.plugin`), entry-point discovery (`dop.burst.backends` and `dop.commands`), local worker slot tracking, `when-busy` / `under_minutes` / `allowed_origins` routing, 3-tier cost brake (`day_usd`, `week_usd`, `month_usd` + `in_flight_usd` + external billing hook), worktree-safe git bundling with `.rwx` exclusion and `tree.txt` verification, `DOP_BURST_MARK` orphan cleanup, 30-second exit-line watchdog, `remote.json` crash re-attachment, multi-task split verdicts, `DOP_EXEC_META_FILE` cost export, and `BACKEND_CONTRACT_CHECKS`.
- `dop-burst-gcp` backend plugin (`dop-burst[gcp]`) targeting Google Cloud Run Jobs (Gen2 MicroVMs) with GCS base-tree caching, 3-day/30-day bucket lifecycle rules, Artifact Registry cleanup policy, least-privilege `dop-burst-runner` service account, `--setup`, and `--sync-image`.
- `dop-burst-rwx` backend plugin (`dop-burst[rwx]`) wrapping the `rwx` CLI with Compute-Optimized sizing, 60-second minimum-billed pricing, `e2e` 8-vCPU cap, fail-closed `rwx billing usage` across month boundaries, git-index staging after patch, `unset CI`, process-substitution log tee, quoted-heredoc `--definition` wrapping, and full `.tar` artifact downloads.
- `dop-burst-local` backend plugin (`dop-burst[isolated]`) executing bundled tasks in an isolated temporary directory for hermetic contract verification.
- Zensical documentation site (`docs/`, `zensical.toml`), contributor guides, ADRs, and strict documentation tests (`tests/test_docs.py`).
