# Research: Ray runner core

Decisions taken while planning `001-runner-core`. Each entry gives the decision, the reason
and the alternatives considered. Nobody could be asked during planning, so every open point
was decided here; entries marked **Confirm** are the ones a reviewer should check first.

Sources:

- Feature specification: [spec.md](spec.md)
- Constitution: [.specify/memory/constitution.md](../../.specify/memory/constitution.md)
- First-release decisions: [dev/adr/0001-first-release-scope-and-runner-design.md](../../dev/adr/0001-first-release-scope-and-runner-design.md)
- Prototype summary: [dev/knowledge/prototype.md](../../dev/knowledge/prototype.md), code on
  branch `dga/feat-ray-runner-j1988` of `nornir-sandbox`
- Private Nornir uses: [dev/knowledge/nornir-private-api.md](../../dev/knowledge/nornir-private-api.md)
- Nornir 3.7.0b1 source as installed: `nornir/core/plugins/runners.py`, `nornir/core/run.py`,
  `nornir/core/task.py`, `nornir/core/operations.py`, `nornir/plugins/runners/__init__.py`
- Ray 2.60.1 source as installed: `ray/_private/worker.py` (`ray.wait` accepts
  `ObjectRefGenerator`), `ray/cluster_utils.py`, `ray/runtime_env/runtime_env.py`

## R1. How the driver records results: reuse Nornir's own runners

**Decision**: `RayRunner.execute` hands a driver-side stand-in task (`RemoteTask`) to Nornir's
public `ThreadedRunner.execute`; `RayRunner.aexecute` hands it to `AsyncioRunner.aexecute`.
Nornir core then records every host, fires the top-level processor events, applies
cancellation and deadlines and feeds streams, exactly as with the built-in runners. The
stand-in task sends the real task to the host's worker and relays the worker's events back
(partial results, subtask events, final results).

**Rationale**: principle I requires the same results, partial results and events as
`ThreadedRunner` and `AsyncioRunner`. Reusing them removes a whole class of differences.
They are public classes, so principle II is kept. The prototype used the same approach and
it worked (`runner.py` on the prototype branch).

**Alternatives considered**:

- A coordinator of our own on `RunContext.start_host` / `astart_host`: would let a host start
  only when its worker has a free slot, but duplicates the subtle cancel and drain logic of
  `_ThreadedRun` and `_AsyncioRun`, which are private and cannot be imported.
- Recording results directly into `RunContext`: needs private `_HostState` methods.

**Consequence**: the driver runs at most `total_slots = live workers × hosts_per_worker`
hosts at once (`ThreadedRunner(num_workers=total_slots)`, `AsyncioRunner(num_workers=total_slots)`).
A host's deadline starts when the driver starts it, as with `ThreadedRunner`; if rendezvous
hashing gives one worker more hosts than the others, a host can wait at that worker while
its deadline runs. Balanced placement is a later feature (ADR 0001).

## R2. Driver-side stand-in task and Operations

**Decision**: `RemoteTask` is a subclass of Nornir's `Task`, defined in the adapter module
`src/nornir_ray/_nornir_adapter.py`. It wraps a copy of the user's task (`inner`) and
overrides three hook methods:

- `_resolve_call(host, asynchronous)` and `_aresolve_call(host)`: call the same method on
  `inner`. For a plain task this does nothing. For an Operation (`_OperationTask`) this
  selects the task registered for the host's platform and builds the host's input on the
  driver, so selection errors (`OperationNotRegisteredError`, `SyncTaskOnAsyncRunError`,
  `AsyncTaskOnSyncRunError`, `OperationInputError`) are raised and recorded exactly as with
  the built-in runners. Then it builds the call for the worker and sets `self.task` to the
  relay function.
- `_check_result(result)`: sets `inner.host` and returns `inner._check_result(result)`, so an
  Operation's output check runs on the driver, on the rebuilt result. When the check
  replaces the result, the `ray` attribute is copied to the new result.
- `copy()`: returns a new `RemoteTask` around `inner.copy()`.

`self.params` is set to `inner.params`, and the relay function is wrapped with
`functools.wraps(inner.task)`, so processors see the same task name and parameters.

For an Operation, the call carries the Operation name, the platform, the connection, the
qualified name of the task selected on the driver and the built input, not the task
function. The worker looks the task up in its own `OperationRegistry`. If the worker has no
registration, or a different task, the host fails with `OperationTaskNotOnWorkerError`,
whose message says the task must be registered through the `nornir.plugins.operations` /
`nornir.plugins.operation_tasks` entry points to reach the workers (spec story 2,
scenario 3).

**Rationale**: keeps selection, input building and the output check on the driver, where
Nornir's code runs unchanged; keeps the user's per-host `params` callable on the driver, so
it need not be serializable. Sending the Operation by name makes runtime-only registrations
fail with a clear error instead of silently shipping a function the worker cannot find in
its registry.

**Alternatives considered**: running the whole Operation on the worker (the per-host
`params` callable would then need to be serializable, and the output check error would be
built on the worker); shipping the selected function (would hide the runtime-registration
limit the spec asks to report).

## R3. Worker processes: one Ray actor per worker slot, serving many hosts

**Decision**: `TaskWorker` is an asynchronous Ray actor (its methods are `async def`, so they
run on one event loop). Each node runs `workers_per_node` of them (default 4, FR-012). Each
worker:

- runs sync tasks in a `ThreadPoolExecutor` of `hosts_per_worker + max_abandoned_calls`
  threads, through `loop.run_in_executor(executor, run.start_host, task, host)`;
- runs async tasks on its event loop with `run.astart_host(task, host)`;
- admits at most `hosts_per_worker` calls at once (an `asyncio.Semaphore`), sync and async
  together; further calls wait in arrival order;
- keeps one `HostSlot` per host (the `Host` object with its open sessions, an
  `asyncio.Lock`, and the fingerprint of the inventory data it was built from);
- runs each call through a worker-local `RunContext` with no deadlines (deadlines are
  applied on the driver), so `task.checkpoint()`, `PartialResult` reporting and
  cancellation behave as on the driver;
- is created with `num_cpus=0`, `max_restarts=0`, `max_task_retries=0`,
  `scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False)`, and two
  concurrency groups: the default one for `run` calls, and `control` (16) for `cancel`,
  `abandon`, `status`, `ping` and `close`, so control calls are never queued behind runs.

Workers are not detached: Ray stops them when the driver process exits (ADR 0001, "Actors
live as long as the driver process").

**Rationale**: spec FR-012 and SC-004 (worker count independent of host count); the async
actor event loop lets one process hold hundreds of sessions and calls.

**Alternatives considered**: the prototype's one actor per host (thousands of processes at
the target scale; rejected in ADR 0001); a sync actor with `max_concurrency` threads (no
event loop for async tasks).

## R4. Host assignment: rendezvous hashing over worker identities

**Decision**: a pure function `assign(host_names, worker_ids) -> dict[host, worker_id]` in
`src/nornir_ray/assignment.py`. The score of a pair is the first 8 bytes of
`hashlib.blake2b(f"{host}\0{worker_id}")`; a host goes to the worker with the highest
score. A worker's identity is `"<node_id>/<slot index>"`, so a worker replaced in the same
slot keeps its identity and its hosts. Assignments are computed at the start of each run
over the live workers.

**Rationale**: FR-013 (depends only on host and available workers; moves only hosts of a
removed or added worker). `blake2b` is stable across processes, unlike Python's `hash()`.

**Alternatives considered**: consistent hashing on a ring (needs virtual nodes to balance);
round-robin (moves many hosts when a worker is added).

## R5. Sessions between runs, and inventory changes

**Decision**: each call carries a copy of the host without its sessions (`detach_host`, in
the adapter module) and a fingerprint of the host's inventory data (`blake2b` of the
cloudpickled detached host). The worker reuses its kept `Host` object, and so its open
sessions, when the fingerprint is unchanged. When it changed, the worker closes the old
sessions (`Host.close_connections()` / `aclose_connections()`) and keeps the new copy.

A host's slot is dropped, so its next call opens new sessions, when:

- a sync call for it is abandoned after a deadline (R7);
- its worker is replaced or dies;
- the process exits.

A session marked broken is handled by Nornir itself on the worker, since the task runs
there against the kept `Host` (spec story 3, scenario 2).

**Rationale**: FR-014; reopening when inventory data changes avoids running against stale
credentials or addresses, using only public `Host` methods for the close.

**Alternatives considered**: send the host only once and ignore later changes (stale data);
move the session state into the new `Host` object (more private attributes).

## R6. Cancellation

**Decision**:

- On cancellation, the driver sends `cancel(call_id)` to the worker of every call of the
  run that is still running (a cancel callback registered with `run.add_cancel_callback`).
- The worker calls `cancel()` on the call's local `RunContext`. A sync task stops at its
  next checkpoint; for an async task the worker also cancels the asyncio task, so it stops
  at the call it awaits (FR-018).
- Sync relay: when `TaskCancelledError` reaches the relay (from `task.checkpoint()` in its
  wait loop, or thrown in at a `yield`), the relay stops yielding partial results and
  waits for the worker's final result, which holds the interruption and the subtask results
  completed before it, as `ThreadedRunner` records them.
- Async relay: on `asyncio.CancelledError`, the relay sends `cancel`, waits up to 5 seconds
  (shielded) for the worker's final result to copy the completed subtask results into
  `task.results`, then re-raises the cancellation so Nornir records the host as
  `AsyncioRunner` does.
- Workers and sessions are kept.

**Rationale**: FR-018 and principle I (the cancelled host's record holds the same subtask
results as with the built-in runners).

## R7. Deadlines and abandoned calls

**Decision**:

- Deadlines (`per_host_timeout`, `timeout`) are applied on the driver by Nornir core, as
  with the built-in runners; the deadline error is Nornir's `TaskTimeoutError`.
- Sync: the relay waits on the worker with `ray.wait([events], timeout=0.2)` and calls
  `task.checkpoint()` between waits. On `TaskTimeoutError` it sends `abandon(call_id)` and
  returns at once (Nornir already recorded the host). The worker cancels the call's local
  run (in case the task reaches a checkpoint), marks the call abandoned, discards anything
  it produces later, and drops the host's slot so the next call opens new sessions. The
  blocked thread closes the old `Host`'s sessions when its call returns.
- Async: the deadline cancels the relay; this is handled as a cancellation (R6). The
  session is kept, since the async task stopped at the call it awaited.
- A worker counts its abandoned calls that are still running. At the start of each run the
  driver reads `status()` of each worker and replaces a worker whose count is above
  `max_abandoned_calls` (default 4) and which has no call in flight from this process. A
  worker that still has calls in flight is replaced at a later run.

**Rationale**: FR-019 and ADR 0001 ("Its thread is left to finish ... An actor with too many
such threads is replaced between runs"). Spare threads (`max_abandoned_calls`) keep the full
`hosts_per_worker` capacity while up to that many calls are abandoned.

**Alternatives considered**: kill the worker at the first deadline (the prototype's rule;
breaks the sessions of every other host on the worker, against spec story 5, scenario 4).

## R8. Defaults the plan had to fix

| Setting | Default | Reason |
|---------|---------|--------|
| `workers_per_node` | 4 | Spec FR-012 and ADR 0001 |
| `hosts_per_worker` (sync thread pool size, and limit of async hosts at once, per worker) | 16 | 4 workers × 16 = 64 hosts at once per node; the same order as `ThreadedRunner`'s 20 threads on one machine, with room on clusters. No performance claim is made (principle VI); the benchmark is feature 003 |
| `max_abandoned_calls` | 4 | Worker replaced when more than 4 abandoned sync calls are still running; each worker keeps 4 spare threads so capacity is unchanged until then |
| `connect_timeout` | 10 s | Bounds the reachability probe and `ray.init` for roles `server` and `worker`; keeps SC-006 (fail within 30 s) with margin |
| `worker_start_timeout` | 60 s | Time for new workers to report ready; covers worker process start on a loaded node |
| Relay wait interval (internal constant) | 0.2 s | How often a sync relay checks its host's deadline. Not a setting |
| Async cancel grace (internal constant) | 5 s | How long an async relay waits for the worker's final result after a cancellation. Not a setting |

## R9. Connecting to Ray, roles and Ray lifetime

**Decision**:

- `both`: if `ray.is_initialized()`, use that Ray and never stop it (FR-011). Otherwise call
  `ray.init(address="local", include_dashboard=False)`, so a new Ray starts on this machine
  even when the machine has joined a cluster, record that the runner owns it, and register
  `atexit` shutdown. `RayRunner.close()` stops owned Ray when no other open `RayRunner` in
  the process uses it.
- `server` / `worker`: check that the address accepts TCP connections within
  `connect_timeout`, then call `ray.init(address=address)` in a helper thread joined with the
  same timeout. Any failure, or the timeout, raises `RayClusterUnreachableError` naming the
  address. Never fall back to local Ray (principle IV, FR-010).
- If Ray is already initialized in the process with a different address than the one
  configured, raise `RunnerSettingsError` before any host starts.
- Nodes that run workers: live nodes with `CPU > 0`. In role `server` the driver's own node
  (`ray.get_runtime_context().get_node_id()`) is excluded. If no node qualifies, the run
  fails before any host starts with `NoWorkerNodeError`.
- Before `ray.init`, set `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` with `os.environ.setdefault`, so
  under `uv run` workers use the driver's environment (carried over from the prototype, but
  at connect time rather than at import, so importing the package changes nothing).
  Superseded by `dev/adr/0002-turn-off-ray-uv-runtime-env-at-import.md`: Ray reads the
  variable only when `ray` is imported, so the package sets it in `nornir_ray/__init__.py`.
- The prototype's private Ray parameter `ray.init(_node_ip_address=...)` is not used. If a
  lab setup needs it, it is a later decision.

**Rationale**: FR-008 to FR-011, principle IV, SC-006.

## R10. Settings and their sources

**Decision**:

- The code layer is the keyword arguments given to `RayRunner(...)`. Only arguments that
  are not `None` count.
- The configuration layer is `task.nornir.config.runner.options` when
  `config.runner.plugin == "ray"`, read at the first run. When Nornir builds the runner from
  its configuration, both layers hold the same values.
  Changed after the review: when `InitNornir` builds the runner (`nornir.init_nornir.load_runner`),
  the options it receives count as the configuration layer only, so errors and
  `RunnerSettings.sources` name `config`. Role `both` with an address is a `RunnerSettingsError`
  at the first run.
- Then `RAY_ADDRESS` (address only), then the defaults (R8).
- `role` defaults to `both` when no address is resolved, and to `worker` when an address is
  resolved but no role is given. **Confirm**: the spec fixes the default only when there is
  no address; `worker` was chosen because it keeps the behaviour of a plain `ray.init(address)`.
- The check that roles `server` and `worker` have an address runs at the first run, after
  the configuration is merged and before any host starts (spec story 4, scenario 4). A role
  set in code with the address only in the configuration is valid (critique
  2026-11-29, replacing the earlier rejection at creation).
- `per_host_timeout` and `timeout` are read by Nornir core from `run_options` before the
  run starts, so for a runner created in code they come from the code layer and the
  defaults only.
- Host settings: the inventory key `ray` (with Nornir's inheritance through groups and
  defaults); `site` is its only key in this feature. With `site_key` set, the site is read
  from that data key instead. Unknown keys under `ray` are logged at warning level and
  ignored, so inventories written for later versions still run.

**Rationale**: FR-005 to FR-007, spec story 4 scenario 5, ADR 0001 ("`site_key` lets an
inventory use another data key").

## R11. Task serialization and exceptions

**Decision**:

- Before any host starts, the driver serializes the task function and its parameters with
  `ray.cloudpickle` (for an Operation with one input for all hosts, the input). Any failure
  raises `TaskNotSerializableError(task_name, reason)` and no host starts (FR-020). An
  Operation's per-host input is built at host start; if it cannot be serialized, only that
  host fails with the same error.
- Functions importable from a module are serialized by reference, so workers need the same
  packages installed as the driver (FR-025). Functions defined in `__main__` (scripts,
  notebooks) are serialized by value by cloudpickle, as Ray does for its own remote
  functions; the runner never ships packages or sets a `runtime_env`. **Confirm**: FR-025
  says "by reference"; this plan reads it as "the runner does not ship code", because
  refusing `__main__` functions would break scripts and notebooks.
- Exceptions raised on a worker travel as is when they pickle and unpickle; otherwise as a
  payload rebuilt without calling the constructor (the prototype's `ExceptionPayload`,
  needed for Nornir's own exceptions); otherwise as `RemoteTaskError(type_name, message,
  host)` (FR-021).

## R12. Subtask processor events

**Decision**: the worker forwards `subtask_instance_started` and
`subtask_instance_completed` as events in the call's stream, in order with partial results.
The driver relay calls the same hooks on the run's processors, with a stand-in subtask
(`Task` with the subtask's name, severity level, parameters when they could be serialized,
`parent_task` set to the driver task, `host` set) and the rebuilt results.

**Rationale**: principle I asks for the same events; with `ThreadedRunner` these hooks fire
on the driver.

**Known difference**: the `task` attribute of the stand-in subtask is not the user's
function, and subtask parameters that cannot be serialized are replaced by an empty dict.
Hooks fire when the relay receives them, not while the subtask runs.

## R13. The `ray` result attribute

**Decision**: the top-level `Result` built from a worker's final result gets the attribute
`ray`, a frozen dataclass `RunLocation(node_id, node_name, site, worker_id)`. `site` is
`None` when the host has none (the spec says "empty"). Results that Nornir records without
a worker result (cancelled before start, deadline, worker died, unsendable task) have no
`ray` attribute; the error of a dead worker names the node and the worker. Subtask results
have no `ray` attribute.

**Rationale**: FR-023 asks for one documented attribute; Nornir creates the interruption
results itself, and adding the attribute there would need private code.

## R14. Errors

**Decision**: `src/nornir_ray/errors.py` defines `NornirRayError(Exception)` and these
subclasses:

- `TaskNotSerializableError(task_name, reason)`
- `RayClusterUnreachableError(address, reason)`
- `WorkerDiedError(host, node, worker_id, reason)`
- `RemoteTaskError(type_name, message, host)`
- `OperationTaskNotOnWorkerError(operation, platform, connection, host)`
- `NoWorkerNodeError(role, address)`
- `RunnerSettingsError(NornirRayError, ValueError)`

Each pickles with its constructor arguments (`__reduce__`), so it can travel between
processes. The first four are the ones FR-022 requires.

## R15. Process-wide state

**Decision**: the Ray connection and the worker pools are held in a module-level registry in
`cluster.py`. Runners in the same process with the same pool settings (`workers_per_node`,
`hosts_per_worker`, `max_abandoned_calls`) share one pool, so host sessions survive even when
Nornir is initialized again, or `with_runner` creates a new `RayRunner`. Two runs started
concurrently that reach the same host wait on the host's lock on the worker, so they never
use its sessions at the same time.

## R16. Testing on a real Ray

**Decision**:

- A session fixture starts one local Ray with `ray.init(address="local", runtime_env=...)`
  for the test run; runners then use it (FR-011 path "Ray already running").
- Simulated connections and Operation tasks must exist on workers, which are other
  processes. A fixture writes a test-only `dist-info` directory with an `entry_points.txt`
  (`nornir.plugins.connections`, `nornir.plugins.operations`,
  `nornir.plugins.operation_tasks`) into a temporary directory, adds it to `sys.path` on the
  driver and to `PYTHONPATH` in the Ray `runtime_env` `env_vars`, so both sides load the
  same plugins through entry points.
- The simulated connection records each session it opens in a named Ray actor
  (`SessionCounter`), so tests count opens per host across processes.
- Multi-node cases (roles `server` and `worker`, node loss) use `ray.cluster_utils.Cluster`
  in a separate test module with its own Ray.
- Tests of Ray started and stopped by the runner, and of process exit, run in a subprocess
  (`subprocess.run([sys.executable, ...])`).
- Parity tests run the same simulated tasks through `ThreadedRunner` / `AsyncioRunner` and
  `RayRunner` and compare, host by host, results, partial results, failure states, stream
  events and processor events, ignoring the `ray` attribute and object identities.

## R17. CI and changelog

**Decision**: see [contracts/ci-and-changelog.md](contracts/ci-and-changelog.md). GitHub
Actions runs ruff, ty and pytest in every cell of a matrix of Python 3.10 and 3.14 × Ray
`lowest` (2.60.1) and `latest` (newest `<3`). Towncrier with fragments in `changelog.d/`,
Markdown output in `CHANGELOG.md`; a pull request job fails when no fragment is added.
`towncrier` is a dev dependency only, so no ADR is needed (the constitution asks for one only
for new runtime dependencies).

## R18. Prototype modules carried over

| Prototype module | Decision |
|------------------|----------|
| `wire.py` | Reuse the event and exception-payload design. `detach_host` moves to the adapter module. Add call identity, Operation call, subtask events and the fingerprint |
| `errors.py` | Reuse the idea; rename `HostActorDiedError` to `WorkerDiedError` (a worker serves many hosts) and add the errors in R14 |
| `worker.py` | Rewrite: one actor serves many hosts (R3). Reuse its `_ProgressCollector` and local `RunContext` approach |
| `cluster.py` | Rewrite: worker pool per node instead of actor per host; connect logic follows R9 |
| `runner.py` | Rewrite on the same proxy approach (R1, R2, R6, R7) |
| `placement.py` | Not carried over: site placement and balancing are features 002 and later; rendezvous hashing is reimplemented in `assignment.py` |
