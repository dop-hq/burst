# Routing and cost

Every `dop-burst` invocation decides whether to run locally or on a remote target and prints a one-line explanation on `stderr` before starting.

## Route decision flow

The router evaluates overrides, duration history, local worker availability, origin guards, and cost brakes in fixed order.

```mermaid
flowchart TD
    START["dop-burst cmd"] --> BROKEN{"policy state and profile readable?"}
    BROKEN -->|"no, --target unknown"| USAGE["Exit 2"]
    BROKEN -->|"no, otherwise"| LOC["Run locally"]
    BROKEN -->|yes| KNOWN{"target, route and prefer entries known?"}
    KNOWN -->|no| USAGE
    KNOWN -->|yes| ENV{"DOP_BURST=0 or mode=never?"}
    ENV -->|yes| LOC
    ENV -->|no| UNDER{"when-busy and expected < under_minutes?"}
    UNDER -->|yes| LOC
    UNDER -->|no| SLOTS{"when-busy and local workers free?"}
    SLOTS -->|yes| LOC
    SLOTS -->|no| CAND["Walk route.prefer targets"]
    CAND --> CHECK{"opt_in, allowed_origins, billing & limits ok?"}
    CHECK -->|yes| REM["Burst to target"]
    CHECK -->|no| NEXT{"More targets in prefer?"}
    NEXT -->|yes| CAND
    NEXT -->|no| LOC
```

1. If `DOP_BURST=0` or the effective mode is `never` (`--local`), the command runs locally.
2. Under `when-busy`, if `history.json` holds a prior local duration below `under_minutes`, the command stays local so short runs avoid remote overhead.
   A call with `--extra-task` has a history of its own, apart from the command without it.
3. Under `when-busy`, if at least `workers_needed` local slots are free out of `local_workers`, the command runs locally.
4. Otherwise, routing walks `route.prefer` (or the single `--target` override) and picks the first target that passes every guard:
   - `opt_in`: an `opt_in: true` target is skipped in automatic routes unless selected explicitly with `--target <name>`.
   - `allowed_origins`: when non-empty, `git remote get-url origin` (normalized across SSH and HTTPS) must match an entry before billing or upload runs; a rejection names the origin without its user part.
   - `read_billed_cost`: when a backend implements external billing lookup, any CLI or parse failure rejects that target fail-closed instead of assuming `$0.00`.
   - Cost brake: `spent + in_flight_usd + estimated_cost_usd` must stay within `day_usd`, `week_usd`, and `month_usd`.
     A target whose backend cannot estimate the run is skipped.
5. When no target qualifies, `dop-burst` falls back to local execution and prints every rejection reason on the route line.

The cost brake checks a run and registers it as in flight under one lock (`brake.lock` in the cache directory), so of parallel runs that together exceed a limit only those that fit start remotely.
`read_billed_cost` is read before the lock.
`--dry-run` registers nothing.

A run that stays local because slots are free, and then finds them taken, decides its route once more: it bursts if a target takes it, and otherwise waits for a slot.

A local run executes the command and every `--extra-task` in the directory it was started in.

## Unknown names and unreadable state

A call that names a target or route the effective policy does not define exits `2` before anything runs, `--local` and `--dry-run` included.
The same holds for an unknown name in the `prefer` list of the selected route and for an unknown `default_route`.
The route `default` needs no entry under `routes`; without one, every target is a candidate.

An unreadable `policy-state.json` or an unknown profile keeps the run local, and the route line says why.
Such a layer can define routes, so route names and `prefer` entries are then left unchecked, and only an unknown `--target` exits `2`.

## Split

`split` spreads remote runs over several targets by share instead of sending all to the first of `route.prefer`.
Before the guards run, the split targets among the candidates are ordered by how far each is below its share, counted over the last `sum(shares) - 1` remote runs (finished ones, failed ones included, and live ones).
A target the guards reject drops out for that run and the next takes it; a target that had all runs for a while is not caught up on afterwards.
The share counts runs, not dollars, and `--target` bypasses it while the run still counts.
Runs decided at the same moment can pick the same target.
A repeated run over identical content reuses or re-attaches to an earlier remote run only on the target it is sent to.

## Local worker slots

Active runs write a PID-stamped JSON note to `~/.cache/dop/burst/runs/<run-id>.json` and remove it on exit.
`list_active_runs` checks liveness with `os.kill(pid, 0)` and prunes stale notes left by crashed processes.
Free local workers equal `local_workers` minus the sum of `workers` held by live local runs (excluding the calling PID).

A run takes `--workers` slots, or as few as `--min-workers` if no more are free.
A large run, one that asks for more than one slot, with or without `--min-workers`, that still waits after its bound (10 minutes, or half of `--wait-timeout-min` if that is shorter) keeps free slots for itself: other runs may take only what exceeds its `--workers`.
Among several such runs, the one waiting longest comes first.

One exception lets a short run pass, because it does not delay the large run.
It takes free slots despite the reservation when all of the following hold:

- The oldest keeping run asks for more slots than are free.
- The duration history holds an expected local duration for the short run.
- Every held slot has an expected end that lies in the future.
- The short run is expected to end no later than the first of those ends.

Expected ends come from the duration history, so a short run that overruns its expectation can delay the large run.

## Three-tier cost brake and ledger

Every remote run that started an execution, with or without a verdict, appends one locked JSON line to `~/.cache/dop/burst/cost.jsonl` with its UTC timestamp, `run_id`, `target`, `backend`, `cost_usd`, `duration_seconds`, `cpus`, `memory_gib`, and `exit_code`.
A ledger line that cannot be read counts for nothing: `dop-burst` skips it, names its number in a warning on `stderr`, and goes on.

- `day_usd`: spend since `00:00` UTC today.
- `week_usd`: spend over the rolling 7-day UTC window.
- `month_usd`: spend since day `1` of the current UTC calendar month.
- `in_flight_usd`: sum of `estimated_cost_usd` across currently live remote runs for that target.

The estimate covers every task that starts at the size it starts with: on `gcp` and `gcp-spot` the largest `cpus` and `memory_gib` of all tasks, and with `--definition` the tasks of the file.

When a backend supplies an `ExternalCostReading` (`read_billed_cost`), the brake takes `max(local_ledger, external_billed)` per window to absorb provider billing lag.
A limit set to `0` disables remote execution for that target immediately.

## Route line examples

```text
burst: uv run pytest -q -> local (workers free (need 1, 5 free of 5))
burst: uv run pytest -q -> gcp-ultra (gcp, 4 cpus / 8 GiB, est. ~$0.0042; month $0.12 / $35.00)
burst: uv run pytest -q -> local (all remote targets skipped (gcp-ultra: month limit reached: $34.95, est. ~$0.1000 > $35.00/month))
```
