# Policy

`dop-burst` reads its configuration from the `burst:` section of a shared `policy.yaml` file and ignores sibling `dop flow` sections (`accounts`, `routes`, `experiments`, `enforcement`).

## File lookup order

1. Explicit `--policy <path>` CLI flag.
2. `DOP_POLICY` environment variable.
3. `~/.config/dop/policy.yaml`.
4. `~/.config/dopflow/policy.yaml`.

When no policy file exists, `dop-burst` runs locally with no default remote targets configured.
A policy file that cannot be read or parsed, or whose `burst:` section is invalid, exits `2` with [a one-line message](execution.md#exit-codes) before anything runs.
Configure your targets (for example `project`, `region`, and `bucket` for GCP) in `~/.config/dop/policy.yaml`.

## Top-level `burst:` keys

- `under_minutes`: expected local wall time in minutes below which `when-busy` runs stay local (default `3.0`).
- `local_workers`: total local worker slot budget on this machine (default `5`).
- `default_route`: route key used when `--route` is omitted (default `"default"`); any other value names an entry under `routes`.
- `default_profile`: profile name active when no profile is stored or set by environment (optional).
- `profiles`: mapping of profile name to partial overrides for `under_minutes`, `local_workers`, `default_route`, `cpus`, `memory_gib`, `limits`, `routes`, `parts`, `workers`, `small_below`, and `small_least`.
- `parts`: default mapping of `<kind>:<part>` to `"local"` or `"remote"`.
- `workers`: default mapping of worker size keys to local slot counts.
- `small_below`: default mapping of kind names to file-count thresholds for small runs.
- `small_least`: minimum local worker slots a small run may start on rather than wait (default `2`).
- `targets`: mapping of target name to target configuration.
- `routes`: mapping of route name to `{mode, prefer}`.
- `split`: mapping of target name to a positive whole share of the remote runs, such as `{gcp-ultra: 2, rwx-reserve: 1}` (default `{}`, the `prefer` order alone decides).

## Target keys (`burst.targets.<name>`)

- `backend`: registered backend plugin name (`"gcp"`, `"rwx"`, `"isolated"`).
- `opt_in`: skip this target in automatic routes unless named with `--target` (default `false`).
- `cpus`: default remote vCPU count (default `4`).
- `memory_gib`: default remote memory in GiB (default `8`).
- `timeout_minutes`: default remote task timeout in minutes (default `30`).
- `allowed_origins`: list of permitted git `origin` URLs or `["*"]` (default `[]`, meaning unrestricted).
- `limits`: spend cap object under `#limits` below.
- `options`: backend-specific key-value map (`project`, `region`, `bucket`, `repo`, `image_tag`, `definition`, `rwx_bin`); any change to it starts a new remote run instead of reusing an earlier one.

## Limits (`limits`)

- `day_usd`: maximum UTC daily spend in USD (default `3.0`).
- `week_usd`: maximum rolling 7-day UTC spend in USD (default `10.0`).
- `month_usd`: maximum UTC calendar month spend in USD (default `35.0`).

Setting any limit to `0` disables remote execution on that target immediately.
A limit is a finite number of at least `0`; `.nan` and `.inf` make the policy invalid, and `--set-override` refuses them with exit `2`.

## Routes (`burst.routes.<name>`)

- `mode`: `"always"`, `"when-busy"`, or `"never"` (default `"when-busy"`).
- `prefer`: ordered list of target names to try before falling back to local execution (default `[]`, which tries every target).

Every name in `prefer` is a key of `targets`; an unknown one exits `2`.

## Runtime state

`--set-profile`, `--next-profile`, and `--set-override` persist their choice in `policy-state.json` in the cache directory.
When that file or one of its overrides cannot be read, every run stays local and names the file on its route line, because a lost override could have lowered a limit.
`--set-profile`, `--next-profile`, `--set-override`, and `--unset-override` then exit `2` and leave the file as it is.
`--reset-policy` removes it.

## Environment overrides

- `DOP_BURST=0`: forces local execution for the current invocation.
- `DOP_POLICY`: overrides the `policy.yaml` path.
- `DOP_BURST_PROFILE`: selects a named profile from `burst.profiles` for the current invocation.
- `DOP_BURST_CPUS`: overrides remote target `cpus` for the current invocation.
- `DOP_BURST_DAILY_USD`: overrides `limits.day_usd` across all targets for the call.
- `DOP_BURST_WEEKLY_USD`: overrides `limits.week_usd` across all targets for the call.
- `DOP_BURST_MONTHLY_USD`: overrides `limits.month_usd` across all targets for the call.
- `DOP_BURST_FRESH=1`: skips finished remote content-key reuse for the current invocation.
- `DOP_BURST_CACHE_DIR`: overrides `~/.cache/dop/burst` for active runs, slot locks, policy state, history, and `cost.jsonl`.

A spend variable that is not a finite number of at least `0` prints a policy warning and leaves the policy limit in force.

## Example

```yaml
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
      cpus: 8
      limits:
        day_usd: 5.0
        week_usd: 15.0
        month_usd: 40.0
  routes:
    default:
      mode: when-busy
      prefer: [gcp-ultra, rwx-reserve]
  split:
    gcp-ultra: 2
    rwx-reserve: 1
```

A target takes part in the split only when the route lists it and it is not `opt_in`; see [Routing and cost](routing.md#split).
