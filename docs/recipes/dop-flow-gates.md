# Running dop flow gates through dop burst

This recipe wires `dop-burst` into a `dop flow` workflow so heavy test gates and in-lane agent test commands burst to Google Cloud Run Jobs while local worker slots are saturated, stay strictly inside a `$35/month` cap below a `$40/month` Google AI Ultra GCP credit allotment, and fall back locally if the cap is reached.

## 1. Configure `~/.config/dop/policy.yaml`

Place the `burst:` section beside your existing `dop flow` `accounts:` and `routes:` in the same file:

```yaml
accounts:
  claude-main:
    harness: claude

burst:
  under_minutes: 3.0
  local_workers: 5
  default_route: default
  targets:
    gcp-ultra:
      backend: gcp
      cpus: 4
      memory_gib: 8
      timeout_minutes: 30
      allowed_origins:
        - github.com/dop-hq/burst
      limits:
        day_usd: 3.0
        week_usd: 10.0
        month_usd: 35.0
      options:
        project: my-gcp-project
        region: europe-west3
        bucket: my-gcp-project-dop-burst
        repo: dop-burst
        image_tag: base
    rwx-reserve:
      backend: rwx
      opt_in: true
      cpus: 8
      limits:
        day_usd: 5.0
        week_usd: 15.0
        month_usd: 40.0
  routes:
    default:
      mode: when-busy
      prefer: [gcp-ultra]
```

## 2. Call `dop-burst` from `workflow.yaml` `exec` nodes

In `dop flow`, test commands remain external `exec` nodes (ADR-0001 Decision 2).
Wrap heavy gates with `exec dop-burst --when-busy`:

```yaml
modules:
  gate:
    type: exec
    cmd: "exec dop-burst --when-busy -- uv run pytest -q"
```

When the machine is idle, `gate` executes locally with zero cloud latency.
When parallel lanes fill all `local_workers` slots, `gate` bursts to `gcp-ultra`, streams live output, verifies `tree.txt`, and returns the exact `pytest` exit code.

Keep the `exec`: it lets `dop-burst` replace the shell that runs `cmd`, so that the caller signals `dop-burst` itself.
Without it a shell such as `dash` stays the parent and dies on `SIGTERM` at once, and `dop flow` then kills what is left of the group, `dop-burst` included, before it has cancelled the remote execution.
With it `dop-burst` has the caller's 10-second grace period to end the command or cancel the execution, book the cost and exit `79`.

## 3. Export remote compute cost to `dop flow`

When `dop flow` sets `DOP_EXEC_META_FILE` for an `exec` node, `dop-burst` writes `cost_usd`, `backend`, `target`, `run_id`, and `duration_ms` to that file upon completion.
This lets `dop report` display cloud compute spend alongside LLM session spend without coupling `dop flow` core to any cloud provider.
