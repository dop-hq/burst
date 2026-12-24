# dop-burst

`dop-burst` executes test suites and heavy commands locally while local worker slots are free, and bursts them to pluggable remote backends when slots are busy or requested explicitly, under a hard spend limit.

## Language

### Routing and cost

**Target**:
One named remote execution destination in `policy.yaml` under `burst.targets`, bound to a backend plugin, runner size, timeout, optional `allowed_origins`, and spend limits (`day_usd`, `week_usd`, `month_usd`).

**Route**:
An ordered list of targets (`prefer`) paired with a `mode` (`always`, `when-busy`, `never`) under `burst.routes`.
Routing walks `prefer` in order and picks the first eligible target whose origin guard and cost brake pass, falling back to local execution when none qualifies.

**Mode**:
Whether a command runs locally (`never`), runs remotely whenever a target qualifies (`always`), or bursts remotely only when local worker slots are full and expected local duration is at least `under_minutes` (`when-busy`).

**Slot**:
One unit of the machine's local worker budget (`burst.local_workers`), tracked through live PID files under `~/.cache/dop/burst/runs/`.

**Cost brake**:
The pre-flight spend check comparing `spent + in_flight_usd + estimated_cost_usd` against a target's `day_usd`, `week_usd`, and `month_usd` limits.
A limit of `0` or an unreadable external billing response blocks remote execution fail-closed and keeps the run local.

**Ledger**:
The append-only local spend log at `~/.cache/dop/burst/cost.jsonl`, updated under an exclusive file lock after every ending of a started remote run.

**In-flight cost**:
The sum of `estimated_cost_usd` across currently live remote runs in `~/.cache/dop/burst/runs/`, counted by the cost brake, which checks and registers a run under one lock so parallel lanes never race past a budget.

**External cost reading**:
Spend reported directly by a backend provider's billing API (`ExternalCostReading`), combined conservatively with the local ledger via `max(local, external)` to absorb provider billing lag.

### Packaging and execution

**Bundle**:
The packaged working-tree snapshot (`WorkspaceBundle`) built through a throwaway git index without mutating `.git/index`: a content-addressed base archive, a working-tree delta overlay (including untracked files and permissions), a `deleted_paths` list, and the `expected_tree` hash.

**Expected tree**:
The 40-character git tree SHA-1 computed locally over the working tree excluding runner-hidden paths (`.rwx`), compared against the runner's `tree.txt` after unpacking or patching.
A mismatch exits `78` (`REMOTE_FAILED_EXIT`) so a dropped patch never produces a false green.

**Runner-hidden path**:
A directory excluded from both local and remote `git write-tree` checks (`.rwx`), because remote runner definitions live there and RWX omits `.rwx` from workspace patches.

**Wrapper**:
The execution shell or Python runner around the command that unsets `CI` (unless explicitly requested), stages the patched git index, marks child processes, captures logs, cleans up leftovers, writes `run.json`, and prints the exit line.

**Mark**:
The unique token exported in `DOP_BURST_MARK` so the wrapper locates and terminates every leftover descendant process via `/proc/<pid>/environ`, even detached sessions such as browser processes.
A local run marks its command with a variable of its own (`DOP_BURST_MARK_<run id>`), which a cancel uses the same way.

**Exit line**:
The deterministic final line written by the wrapper after cleanup: `burst: exit=<code> run=<run id> (body ended, <k> processes left...)`.
Only the exit line that carries the run id of the run counts.

**Watchdog**:
The client-side 30-second grace timer started when a task's exit line appears in the live log.
If the remote task stays open past the grace window (for example because an escaped process cleared its environment), `dop-burst` cancels the remote execution to stop billing and keeps the verdict from the exit line.

**Handle**:
The persistent reference (`BurstHandle`, saved in `remote.json` with a content key) to a started remote execution, enabling crash re-attachment instead of paying for a duplicate run.

**Split task**:
An additional task (`--extra-task`) executed besides the primary `run` task (such as `e2e` beside `run`): side by side in one burst job on a remote target, one after another on the local route.
A split run is green only when every task ends with `0`; a remote one takes that from each task's own `run.json`.

### Plugins

**Backend**:
An external execution service or host (Google Cloud Run Jobs, RWX Cloud, an SSH server, or a local isolated directory).

**Adapter**:
A Python distribution implementing the `BurstBackend` protocol, registered under the `dop.burst.backends` entry-point group, and importing `dop-burst` exclusively through `dop_burst.plugin`.

**Contract version**:
The `MAJOR.MINOR` version (`CONTRACT_VERSION`) checked when loading each adapter; an adapter requires the same major version and a minor version no newer than the core.
