# Architecture

`dop-burst` executes commands locally when the workstation has free capacity and bursts them to pluggable remote backends when slots are busy or requested explicitly.
Premises B1 through B5 in [ADR-0001](../adr/0001-architecture.md) draw the boundary between core invariants, backend plugins, and local policy.

## Layers

Three layers keep command semantics, transport, and machine budgets independent:

- **What runs:** any shell command or test suite invoked from a terminal, a `dop flow` `exec` node, or an agent session.
- **Where and at whose cost:** the `burst:` section in `~/.config/dop/policy.yaml` ([Policy](policy.md)).
- **How it runs remotely:** pluggable `BurstBackend` distributions loaded through entry points ([Backends](backends.md)).

The diagram below shows how the core modules connect the command, policy, and backend plugins.

```mermaid
flowchart TB
    subgraph CALLER["caller: terminal, dop flow exec, or agent"]
        CMD["dop-burst / dop burst"]
    end
    subgraph LOCAL["machine: where and at whose cost"]
        POL["~/.config/dop/policy.yaml"]
        CACHE["~/.cache/dop/burst/"]
    end
    subgraph CORE["dop-burst core"]
        RTE["runner.py (decide_route)"]
        SLT["slots.py + cost.py"]
        BND["bundle.py + wrapper.py"]
        REG["plugins.py (entry_points)"]
    end
    subgraph ADP["backend plugins (dop.burst.backends)"]
        GCP["dop-burst-gcp"]
        RWX["dop-burst-rwx"]
        ISO["dop-burst-local"]
    end
    CMD --> RTE
    POL --> RTE
    CACHE <--> SLT
    RTE --> SLT
    RTE --> BND
    RTE --> REG
    REG --> GCP
    REG --> RWX
    REG --> ISO
```

## Core components

The `dop-burst` distribution holds the provider-neutral engine and no cloud backend implementation:

- `protocols.py` defines `CONTRACT_VERSION`, `BurstBackend`, and the Pydantic request, handle, poll, and cost models.
- `plugin.py` re-exports the sole public import surface for backend distributions ([API](api.md)).
- `plugins.py` discovers installed backends via `dop.burst.backends` and checks `contract_version` compatibility.
- `policy.py` parses `burst:` from `policy.yaml`, applies environment overrides, and validates `allowed_origins`.
- `slots.py` tracks live local and remote runs in `~/.cache/dop/burst/runs/` and historical wall durations in `history.json`.
- `cost.py` maintains the locked append-only spend ledger (`cost.jsonl`), evaluates the 3-tier cost brake, and exports `DOP_EXEC_META_FILE`.
- `bundle.py` packages the git working tree through a throwaway index and verifies `tree.txt` against `expected_tree`.
- `cancel.py` turns `SIGINT`, `SIGTERM`, and `SIGHUP` into a cancel, ends a local command and its children, and sends the remote cancel.
- `wrapper.py` marks descendant processes (`DOP_BURST_MARK`), terminates leftovers, and emits the `burst: exit=<code>` line.
- `runner.py` orchestrates routing, local execution, crash re-attachment (`remote.json`), log polling, the 30-second watchdog, the booking of every remote ending, and multi-task verdicts.
- `cli.py` exposes the single-command CLI `dop-burst` and mounts into `dop` as `dop burst`.

## Plugin sockets

Core modules never import backend packages by name; `tests/test_plugin_boundary.py` enforces that invariant.
Backend distributions import `dop-burst` exclusively from `dop_burst.plugin`.

| Socket | Entry-point group | Built-in distributions | Chosen by |
|---|---|---|---|
| `BurstBackend` | `dop.burst.backends` | `gcp` (`dop-burst[gcp]`), `rwx` (`dop-burst[rwx]`), `isolated` (`dop-burst[isolated]`) | `target.backend` in `policy.yaml` |
| Platform CLI | `dop.commands` | `burst` (`dop-burst`) | mounted automatically as `dop burst` |
