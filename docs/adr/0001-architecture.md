# ADR-0001: dop-burst — architecture and premises

| | |
|---|---|
| **Status** | Accepted |
| **Date** | 2026-12-15 |
| **Package** | `dop-burst` · CLI `dop-burst` / `dop burst` (*Deterministic Orchestration Platform*) |

## Context

Autonomous coding lanes run heavy verification commands (unit test suites, type checkers, browser E2E suites) both inside workflow `exec` nodes and inside opaque agent sessions.
A single developer workstation runs fast while idle, but parallel lanes saturate local CPU and RAM.
Cloud test runners solve saturation, yet naive remote wrappers leak money on hung background processes, return false greens when a patch fails silently, or lock a project to one vendor.

`dop-burst` is a standalone, provider-neutral remote execution and cloud-bursting runner that pairs with `dop flow` under the `dop` CLI and works identically from any shell, `exec` node, or agent session.

## The line

A **command** owns what it tests and prints.
A **backend plugin** owns how one external compute provider starts, polls, downloads artifacts from, and cancels an execution.
**`dop-burst` core** owns everything that must hold regardless of provider: local worker slots, `when-busy` routing, `under_minutes` history, `allowed_origins`, the 3-tier cost brake, worktree-safe git bundling, `tree.txt` verification, orphan process cleanup, the 30-second exit-line watchdog, `remote.json` crash re-attachment, and multi-task split verdicts.

## Premises

These premises govern every design decision in `dop-burst`.
A change that breaks or amends a premise requires a new ADR under `docs/adr/`.

**B1. Transport is pluggable; correctness is core.**
Workspace tree verification, orphan process cleanup (`DOP_BURST_MARK`), the exit-line watchdog, crash re-attachment, multi-task verdict aggregation, and the cost brake live in `dop-burst` core so no backend plugin can omit or diverge on them.

**B2. Fail closed on budget and workspace drift.**
An unreadable external billing response, a `0` spend limit, or a run whose `spent + in_flight_usd + estimated_cost_usd` exceeds `day_usd`, `week_usd`, or `month_usd` blocks remote execution and keeps the run local.
A remote run whose `tree.txt` disagrees with `expected_tree` exits `78` (`REMOTE_FAILED_EXIT`) and never reports green.

**B3. Verdicts belong to the command, apart from infrastructure.**
A completed command returns its exact exit code (`0`, `1`, `7`, `124`).
Backend, network, authentication, missing-artifact, or tree-mismatch errors return `78`.
Operator cancellation (`SIGINT`, `SIGTERM`, `SIGHUP`, `--cancel`) cancels the remote execution and returns `79`.

**B4. Opt-in and zero host mutation.**
`dop-burst` computes `expected_tree` through a throwaway `GIT_INDEX_FILE` without modifying `.git/index` or tracked files, cleans up temporary definitions immediately after launch, and bursts only to targets configured in local `policy.yaml`.

**B5. Strict plugin boundary.**
Core modules under `src/dop_burst/` import zero backend packages.
Backend distributions under `packages/` import `dop-burst` exclusively through `dop_burst.plugin`, declare `contract_version`, and pass `BACKEND_CONTRACT_CHECKS`.

## Placement test for a new feature

Ask these four questions in order; the first yes places the feature:

1. **Command.** Does it depend on a project's test framework, reporter, or stamp rules (such as Vitest flags or flaky ledgers)? Keep it in the project's command, outside `dop-burst`.
2. **Backend plugin.** Does it speak the API, CLI, image format, or pricing catalog of one compute provider (`gcp`, `rwx`, `ssh`)? Put it in a backend distribution behind `BurstBackend`.
3. **Policy.** Could two machines running the same repository want different values (budgets, regions, CPU counts, target fallback order, `allowed_origins`, `under_minutes`)? Put it in `policy.yaml` under `burst:`.
4. **Core.** Must it hold for every command and every backend to uphold B1–B5? Put it in `src/dop_burst/`.

## Decisions

1. **Single-command CLI:** `dop-burst` (mounted as `dop burst` via the `dop.commands` entry-point group) uses one command with flags (`--when-busy`, `--always`, `--local`, `--dry-run`, `--setup`, `--sync-image`, `--status`, `--cost`, `--cancel`) rather than nested subcommands.
2. **Unified `policy.yaml`:** `dop-burst` reads the `burst:` section from `~/.config/dop/policy.yaml` (falling back to `~/.config/dopflow/policy.yaml`) and ignores sibling `dop flow` keys so operators maintain one policy file.
3. **Packaging:** Core ships in `dop-burst`; each backend ships as its own distribution under `packages/` (`dop-burst-gcp`, `dop-burst-rwx`, `dop-burst-local`), installed via extras (`dop-burst[gcp]`, `dop-burst[rwx]`, `dop-burst[all]`).
