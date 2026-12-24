# Execution

Once routing selects a remote target, `dop-burst` packages the working tree, launches the backend, streams logs, enforces cleanup and watchdogs, verifies the tested tree hash, and returns the command's exact exit code.

## Remote lifecycle

The sequence below shows how `dop-burst` coordinates workspace verification, log streaming, and artifact settlement across any `BurstBackend`.

```mermaid
sequenceDiagram
    participant C as dop-burst core
    participant B as BurstBackend
    participant R as Remote runner
    C->>C: Create bundle & expected_tree (throwaway index, excl. .rwx)
    C->>B: start(BurstJobRequest)
    B-->>C: BurstHandle -> saved to remote.json
    loop poll until done, watchdog, or deadline
        C->>B: poll(handle, cursor)
        B-->>C: BurstPoll (new log chunks, task status)
    end
    R-->>B: Write tree.txt, run.json, log.txt & burst: exit=<code> run=<run id>
    C->>B: fetch_artifacts(handle, dest_dir)
    C->>C: Verify tree.txt == expected_tree & record cost.jsonl
```

## Workspace bundling and tree verification

`bundle.py` resolves the git index via `git rev-parse --git-path index` so git worktrees (where `.git` is a file) work identically to main checkouts.
It copies the index into a temporary directory outside the repository, stages all working-tree changes (`git add -A`), removes `.rwx` from the throwaway index (`git rm -r -q --cached --ignore-unmatch -- .rwx`), and runs `git write-tree` to produce `expected_tree`.
The real repository index and working tree remain completely untouched.

- `base.tar.gz` holds `git archive HEAD` and is cached remotely by `(repo_id, base_sha)` so repeated runs on the same commit upload only the delta.
- `overlay.tar.gz` and `deleted_paths` carry every tracked edit, untracked file, deletion, symlink, and executable permission bit between `base_sha` and `expected_tree`.
- On the runner, `unpack_and_verify_bundle` extracts `base.tar.gz`, applies deletions and `overlay.tar.gz`, strips `GIT_*` from the environment, runs `git init` and `git write-tree` (excluding `.rwx`), writes `tree.txt`, and rejects any mismatch with `78`.
- Core reads the `tree.txt` of every task again after the run: a mismatch exits `78`, and so does a missing or empty `tree.txt`, whatever the command reported.
- A `--definition` run builds its own workspace and carries no tree check.

## Working directory

A command runs in the directory it was started in, relative to the repository root, on every route.
The bundle always holds the whole working tree, and a backend starts each task in its root.
For a call from a subdirectory, core sends every task as a small `sh` script that changes into that directory and then replaces itself with the command, so the runner needs a POSIX `sh`.
A directory the bundle lacks, such as an empty or git-ignored one, exits `78` without running the command.
`prepare_cmd` runs in the repository root, and the tasks of a `--definition` run where the definition puts them.

## Artifacts

Core fetches artifacts into a directory of the run under `~/.cache/dop/burst/logs/<run-id>/artifacts` and takes the verdict from there only.
With `--artifacts-out <path>` it copies that directory to `<path>` when the run ends.
The copy replaces `log.txt`, `run.json`, and `tree.txt` of an earlier run, in `<path>` and in its `task-<key>/` folders, and leaves other files alone.
A remote run writes its live log into the run directory, which `--status` and `--detail` name.

## Wrapper, process cleanup, and watchdog

Every remote task executes inside the `dop-burst` wrapper (`wrapper.py` or `definition.py`):

- `CI` is unset unless explicitly present in `task.env` so test runners behave identically to local runs.
- `DOP_BURST_DEDICATED=1` and `DOP_BURST_ARTIFACTS` are exported for the command.
- `DOP_BURST_MARK` carries a unique per-attempt token inherited by every child process, including detached browser sessions.
- A `SIGTERM` to the Python wrapper while the command runs ends the command's process group and every marked process, and the wrapper exits without a verdict.
- When the command ends (or hits `timeout_seconds`, exit `124`), the wrapper scans `/proc/[0-9]*/environ` for `DOP_BURST_MARK`, terminates surviving processes (`SIGTERM`, 2-second grace, `SIGKILL`), and prints `burst: exit=<code> run=<run id> (body ended, <k> processes left...)` on a line of its own.
- A process that dropped the mark can still hold the output open, so the wrapper prints the exit line first, reads on for 2 seconds at most, and then writes `run.json`.
- Only an exit line that carries the run id of this run counts, so a command that prints another run's log starts no watchdog and sets no verdict.
- Locally, `runner.py` starts a 30-second watchdog timer when the exit line appears in the live log, or when the backend reports it as `wrapper_exit_code`, and calls `backend.cancel()` if the remote task stays open past the grace window.
- In a run with several tasks the watchdog waits until every open task has printed its exit line, so a short task never ends a longer one.
- A run without a verdict (`78`) records which task gave none, and why, as `error`.

## End of a local command

A local run ends with its command and returns the command's exit code.
A process the command left behind can hold `stdout` open, as a dev server or a build daemon does.
`dop-burst` reads such output for 2 seconds more, then closes the pipe and releases the slots.
The process keeps running, and its next write to that pipe fails.
A cancel during those 2 seconds ends it and returns `79`.

## Deadlines and unreadable polls

Every remote run ends, whether or not its backend can be read.

- A poll is unreadable when `backend.poll()` raises or returns `poll_error`, for example after an expired login, a deleted run, or a lost network.
- After 10 unreadable polls in a row (`MAX_UNREADABLE_POLLS`) the run is cancelled and exits `78` with the last backend error.
- A run still without a result `RUN_RESERVE_SECONDS` (30 minutes) after its longest task timeout is cancelled and exits `78`.
- A backend whose executions rightly outlast that, such as a retried `gcp-spot` task or a `--definition` with dependent tasks, names a longer reserve in `handle.meta["reserve_seconds"]`.
- A run given up is charged from its start and not re-attached.

A command that exceeds its own limit exits `124` with its artifacts, because the platform allows each task `SETUP_RESERVE_SECONDS` (10 minutes) beyond that limit for setup, cleanup, and upload.

## Closed output

When the reader of `stdout` or `stderr` goes away, as in `dop-burst -- cmd | head -1`, `dop-burst` discards further echo and carries on.
The command's output is still drained into the log, a remote run is polled to its end, and the exit code stays the command's.

## Crash re-attachment

Right after `backend.start()` returns, `runner.py` saves `BurstHandle` and a content key under `~/.cache/dop/burst/remote-records/<run-id>.json`.
The content key is a `sha256` over `expected_tree`, the directory relative to the repository root, the tasks, the target's `backend`, `prepare_cmd`, and the target's `options`, which name the runner image or the definition file that does.
It also covers the content of every file under `.rwx` and of the file `options.definition` names, which `expected_tree` may not hold.
Files under `.rwx` whose names start with `.dop-burst-` are the temporary copies of a launch and do not count.
Every ending of the run closes that record: a verdict, a cancel, a tree mismatch, a run given up, and a run `dop-burst` itself fails on, whose execution it cancels.
Every ending also books the cost in the ledger, from the provider's measurement or else from the estimate for the time since the start.
The entry's `cpus` and `memory_gib` are those of the largest task started.
A record stays open only when `dop-burst` is killed outright, and a restarted call with the same content key on the same target within 60 minutes then re-attaches to that execution instead of paying for a second run.
A call whose execution has finished green (exit `0`) within that time reuses its result, unless `--fresh` is passed.
An image rebuilt under the same tag leaves the content key as it is, so pass `--fresh` after `--sync-image`.
After a non-zero exit, a cancel, or a tree mismatch, the same call starts a new execution.

## Cancellation

`SIGINT`, `SIGTERM`, `SIGHUP`, and `--cancel` end a run with `79` and a line in the run history.
A signal the process was started to ignore, as under `nohup`, stays ignored.

- **Waiting for slots:** the run leaves the queue without starting the command.
- **Local run:** the command and its children get `SIGTERM` and after 5 seconds `SIGKILL`, and the slots are released once they are gone.
  Children are the command's process group and every process that carries the run's mark `DOP_BURST_MARK_<run id>` (`-` written as `_`), so a detached session and the command of a nested run end too.
  A process that leaves the group and also clears its environment is out of reach.
- **Before `start`:** nothing is launched.
- **During `start`:** `dop-burst` waits for `start` to return and cancels the execution it names.
- **Remote run:** `backend.cancel()` is sent at once, also while a poll or a download hangs, and `dop-burst` waits 8 seconds at most for it.

A caller that signals a run and kills it 10 seconds later, as `dop flow` does, has to signal `dop-burst` itself: a shell in front of it needs `exec` ([Recipe](../recipes/dop-flow-gates.md)).

## Split tasks and `dop flow` cost export

Passing `--extra-task key:cpus:cmd` adds tasks to the primary `run` task, and the verdict covers all of them wherever the run is routed.
Every task receives the `--env` variables.
Each task needs a key of its own other than `run`, and a `--definition` run takes no `--extra-task`; a call that breaks either rule exits `2`.

A remote run starts the tasks side by side.
A local run starts them one after another in the worker slots of the run, so a failed task does not stop the next one, while a cancelled run starts no further task.
Their output follows the primary output behind `── <key> task ──`.

On a remote run, task `0` unpacks artifacts directly into the destination directory; each secondary task unpacks into `task-<key>/` and appends its full `log.txt` behind `── <key> task ──`.
Multi-task verdicts use `verdict_of`: the first non-zero task exit wins, `0` requires every task's own `run.json` to report `0`, and any missing task verdict exits `78`.
A `--definition` run has no `run.json`, so each of its tasks takes the verdict from its exit line.

When `DOP_EXEC_META_FILE` is set in the environment, `dop-burst` writes `{"cost_usd", "backend", "target", "run_id", "duration_ms"}` there so `dop flow` can journal remote compute cost alongside LLM session cost.

## Progress and groups

A command reports how far it is by printing `burst: progress={"done": 12, "total": 40, ...}` on a line of its own, up to 32,000 characters long.
`dop-burst` keeps the last such object on the live run (`progress_data` in `--status --json`) and leaves the line out of the echoed output and the streamed log.
An optional `text` in it is what `--status` prints as the run's progress; every other field is the command's own.
A remote run with several tasks keeps the last object of each task as `{"tasks": {"<key>": {...}}}`.
A run with a `--label` is titled `<label> · <branch> @ <sha>` in its provider's UI, one without by its command.
A nested `dop-burst` call passes its progress on to the run around it.
`DOP_BURST_RUN_ID` names the run a command was started by, and `DOP_BURST_GROUP` the call it belongs to; runs that share a group belong together, and a caller that starts several runs for one purpose sets `DOP_BURST_GROUP` itself.
A local command reads the number of worker slots granted to its run from `DOP_BURST_WORKERS`, which every task receives.
The number can be lower than `--workers` when `--min-workers` or `local_workers` allows less.
A run that holds no slot (`--ignore-slots`) and a remote run set no `DOP_BURST_WORKERS`.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | command (and every split task) exited `0` and, without `--definition`, verified `tree.txt` |
| `<n>` | command exited with non-zero status `<n>` (red test or build failure) |
| `76` | no local worker slot came free within `--wait-timeout-min` (`SLOT_WAIT_EXIT`) |
| `78` | infrastructure, auth, missing-artifact, missing-directory, or `tree.txt` mismatch error, and any other error of `dop-burst` itself (`REMOTE_FAILED_EXIT`) |
| `79` | cancelled by operator (`SIGINT`, `SIGTERM`, `SIGHUP`, `--cancel`) (`CANCELLED_EXIT`) |
| `124` | task exceeded its configured timeout (`TIMEOUT_EXIT`) |
| `2` | invalid CLI arguments, broken policy, unknown target or route, or a refused `--extra-task`; nothing ran |
| `126` | the command is there but cannot be executed |
| `127` | the command is not found |

A command that cannot start ends like it does in a shell, on a local run and on the `isolated` backend as on the other routes, and `dop-burst` names it in the output and the log.
The `gcp` runner image carries the wrapper, so rebuild it with `--sync-image` to get `126` and `127` there.

A broken policy is a `policy.yaml` that cannot be read or parsed, or whose `burst:` section is invalid.
`dop-burst` says so in one line, `burst: invalid policy <path>: <problem>`.
Any other error of `dop-burst` itself prints one line that starts with `burst:`, so that a gate never reads it as red tests.
A local run that fails this way enters the run history with `78`.
A history or duration entry that cannot be written prints a warning and leaves the command's exit code in place.
