# dop-burst

**Remote execution and cloud-bursting runner** for the Deterministic Orchestration Platform (`dop`).

> Local speed when idle; cloud capacity on demand, under a hard budget.

<!-- --8<-- [start:intro] -->
`dop-burst` separates **what** runs from **where** it runs and **how** spend is capped:

1. **Deterministic execution contract:** packages the local git working tree through a throwaway index (worktree-safe, without mutating `.git/index`), verifies the remote tree hash (`tree.txt`), cleans up orphaned descendant processes (`DOP_BURST_MARK`), watches for hung tasks after the exit line, and returns the command's exact exit code apart from infrastructure failures (`78`).
2. **Pluggable backend adapters:** small Python `Protocol` (`BurstBackend`) discoverable via `dop.burst.backends` entry points (`gcp`, `rwx`, `isolated`, or custom SSH/VPS backends).
   Each adapter imports `dop-burst` exclusively through `dop_burst.plugin` and declares `contract_version` checked against `CONTRACT_VERSION`.
   `dop_burst.testing` ships `FakeBurstBackend` and `BACKEND_CONTRACT_CHECKS` to verify every backend against the same invariants.
3. **Unified local policy (`~/.config/dop/policy.yaml`):** targets, ordered fallback routes (`always`, `when-busy`, `never`), `under_minutes` local fast-path, `allowed_origins` guard, and a fail-closed day/week/month cost brake with in-flight tracking.
<!-- --8<-- [end:intro] -->

<!-- --8<-- [start:quickstart] -->
## Installation

Each backend is its own distribution under `packages/`, installed through extras of `dop-burst` (`gcp`, `rwx`, `isolated`, or `all`):

```bash
uv tool install "dop-burst[all] @ git+https://github.com/dop-hq/burst"          # core plus gcp, rwx, and isolated backends
uv tool install "dop-burst[gcp] @ git+https://github.com/dop-hq/burst"          # Google Cloud Run Jobs backend only
uv sync --group docs                      # editable workspace plus docs build tools
```

## Quickstart

```bash
uv run dop-burst --version
uv run dop-burst --setup                  # provision GCP bucket, Artifact Registry, SA; print the policy snippet
uv run dop-burst --sync-image             # build and push the slim runner base image
uv run dop-burst --dry-run -- pytest -q   # inspect route decision and cost estimate
uv run dop-burst --when-busy -- pytest -q # local when slots are free, cloud when busy
uv run dop-burst --cost                   # check day/week/month spend against policy limits
```
<!-- --8<-- [end:quickstart] -->

## Reference

- [Architecture](docs/reference/architecture.md): layers, core modules, and plugin entry-point sockets.
- [Routing and Cost](docs/reference/routing.md): local slots, `when-busy`, `under_minutes`, `allowed_origins`, fallback routes, and the cost brake.
- [Execution](docs/reference/execution.md): workspace bundling, tree verification, process cleanup, watchdog, crash resume, split tasks, and exit codes.
- [Policy](docs/reference/policy.md): `policy.yaml` `burst:` keys, defaults, and environment overrides.
- [Backends](docs/reference/backends.md): Google Cloud Run Jobs (`gcp`), RWX Cloud (`rwx`), and local isolated directory (`isolated`).
- [CLI](docs/reference/cli.md): single-command surface (`dop-burst` / `dop burst`), flags, and JSON outputs.
- [API](docs/reference/api.md): the provisional `dop_burst.plugin` contract and `BACKEND_CONTRACT_CHECKS`.

## Architecture

- [ADR-0001: Architecture & premises](docs/adr/0001-architecture.md): premises B1–B5 and the placement test every design change is checked against.
