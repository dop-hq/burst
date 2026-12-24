# CLI

`dop-burst` provides one command (`dop-burst`, mounted as `dop burst` and `dop exec` inside the `dop` platform CLI) with execution flags and management flags.
Put `--` before the command so flags belonging to the test runner (such as `pytest -q -k foo`) pass through verbatim.

## Usage

```bash
dop-burst [OPTIONS] -- <command...>
dop-burst --setup | --sync-image | --status | --cost | --cancel <id> | --version
```

## Execution flags

- `--when-busy`: burst remotely only when local worker slots are busy and expected local duration is at least `under_minutes`.
- `--always`: always burst remotely unless blocked by `DOP_BURST=0`, `allowed_origins`, or the cost brake.
- `--local`: force local execution.
- `--target <name>`: select one named target from `policy.yaml` (required for `opt_in: true` targets); an unknown name exits `2`.
- `--route <name>`: select a named route from `burst.routes` (default `burst.default_route`); an unknown name exits `2` while the policy state and profile are readable (see [Unknown names](routing.md#unknown-names-and-unreadable-state)).
- `--profile <name>`: use one named profile from `burst.profiles` for this call.
- `--cpus <n>`: override remote vCPU count for the primary task.
- `--memory-gib <n>`: override remote memory in GiB for the primary task.
- `--timeout-min <n>`: override task timeout in minutes.
- `--workers <n>`: local worker slots needed when running locally (default `1`).
- `--min-workers <n>`: minimum local worker slots a small run may start on rather than wait.
- `--wait-timeout-min <n>`: maximum minutes to wait for local worker slots before exit `76` (default `60`).
- `--ignore-slots`: run immediately without taking local worker slots.
- `--files-count <n>`: file count for file-scaled duration expectations.
- `--label <text>`: short run kind label recorded in run notes and history.
- `--task-id <id>`: task or unit ID associated with the run (defaults to `DOP_TASK_ID` or `BUILD_UNIT`).
- `--commit-run`: mark the active run note as a detached commit run.
- `--fresh`: skip finished remote content-key reuse.
- `--env <KEY=VAL>`: pass an environment variable to the command (repeatable); its value is [visible outside the command](#where-env-values-become-visible), so keep secrets out of it.
- `--extra-task <key:cpus:cmd>`: run an additional task besides `run`, side by side on a remote target and one after another locally (repeatable, for example `--extra-task "e2e:8:pnpm e2e"`); see [Execution](execution.md#split-tasks-and-dop-flow-cost-export).
- `--definition <path>`: wrap and run an arbitrary `.rwx` YAML definition with timeout, cleanup, watchdog, and cost brake.
- `--init <k=v>`: pass an `--init` parameter to `--definition` (repeatable).
- `--artifacts-out <path>`: copy the downloaded artifacts (`log.txt`, `run.json`, `tree.txt`, and custom files) to `<path>` when the run ends, replacing those three files of an earlier run.
- `--dry-run`: print the route decision and cost estimate without starting the command.
- `--policy <path>`: override the `policy.yaml` path.
- `--quiet` / `-q`: suppress live remote stdout echo while still writing `log.txt`.
- `--json`: emit machine-readable JSON for `--dry-run`, `--status`, or `--cost`.

## Where `--env` values become visible

A value passed with `--env` is plain text in these places:

- The argument list of the `dop-burst` process, which `ps` shows to other local users, and your shell history.
- The environment of the command, and whatever the command prints into `log.txt` or its artifacts.
- `rwx`: the arguments of the local `rwx run` process and the `--init` parameters RWX keeps with the run.
  `--definition` runs take their values from `--init` and ignore `--env`.
- `gcp` and `gcp-spot`: `runs/<run id>/input/job.json` in the burst bucket, until the 3-day lifecycle rule deletes it.
- `isolated`: `spec.json` in the run's temporary directory, which stays after the run.

Give a command its secrets through the secret store of the target environment instead.

## Management flags

- `--setup`: bootstrap cloud resources for the selected backend target (`gcp` provisions bucket, Artifact Registry, and service account, then prints the policy snippet to merge on `stdout`).
  Policy files stay as they are.
  Without a target to act on, `--setup` and `--sync-image` name what is missing and exit `2`.
- `--sync-image`: build and push the runner base image (`--dockerfile <path>` supplies a custom Dockerfile).
- `--status`: list live local and remote burst runs (`--history` appends finished runs and `--json` outputs `{"runs": [...]}` for `pult`).
- `--status --watch`: stream one JSON snapshot per line at once, after every change, and every 5 seconds (`runs`, `policy`, `host`), until the reader closes the pipe.
- `--detail <id>`: print Markdown details and log tail for a live or finished run by `run_id`, `execution_id`, or `pid`.
- `--remote <id>`: push a waiting local run from the slot queue to a remote backend (`--force` bypasses route, threshold, and cost guards).
- `--cost`: display today, 7-day, month, and in-flight spend against target limits (`--json` includes `remaining_month_usd`).
- `--cancel <id>`: cancel a live local or remote run by `run_id`, `execution_id`, or `pid` (`--cancel-branch <branch>` cancels every live run on that branch, `--reason <text>` records why); the cancelled run exits `79` ([Cancellation](execution.md#cancellation)).
- `--policy-show`: display the active profile, profile comparison table, overrides, and spend (`--json` outputs structured policy JSON).
- `--set-profile <name>`: persist the active burst profile under `~/.cache/dop/burst/policy-state.json` (`--for <minutes>` lets the default profile return by itself).
- `--next-profile`: cycle to the next configured profile in `burst.profiles` and print the policy.
- `--set-override <KEY=VAL>`: persist one runtime override across every profile.
- `--unset-override <KEY>`: remove one persisted runtime override.
- `--reset-policy`: clear the stored profile choice and all persisted runtime overrides.
- `--prune`: remove cached run logs and remote records older than `--days <n>` days (default `14`).
- `--version` / `-V`: print the installed version and discovered backend plugins.

Each finished run is a line in `~/.cache/dop/burst/runs-history.jsonl`, which `--prune` keeps.
A remote run records `tree` (the source tree it ran), `cpus`, `memory_gib`, `command_seconds` (the command's time on the runner) and the last `progress` report.
`duration_seconds` less `command_seconds` is what start-up and collecting the results took.

## JSON output examples

```json
{
  "place": "remote",
  "reason": "gcp, 2 cpus / 4 GiB, est. ~$0.0174; month $0.00 / $35.00",
  "target": "gcp-ultra",
  "backend": "gcp",
  "estimated_cost_usd": 0.0174
}
```
