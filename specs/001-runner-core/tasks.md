---

description: "Task list for the Ray runner core"
---

# Tasks: Ray runner core

**Input**: Design documents from `specs/001-runner-core/`

**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md),
[data-model.md](data-model.md), [contracts/](contracts/), [quickstart.md](quickstart.md)

**Tests**: Required. Constitution principle III makes test-first non-negotiable: in every phase the
test tasks come first, and each test must fail before the task that makes it pass starts. Tests
that involve Ray run on a real local Ray with simulated tasks and simulated connections; Ray is
never mocked.

**Organization**: Tasks are grouped by user story so that each story can be built and tested on
its own.

**Out of scope for these tasks**: no task pushes the branch or opens, edits or comments on a pull
request. The pull request is handled outside the implementation.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: can run in parallel (different files, no dependency on an unfinished task)
- **[Story]**: the user story the task belongs to (US1 to US6)
- Every description names the files it changes

## Path conventions

Single library package, as in [plan.md](plan.md) "Project Structure": `src/nornir_ray/`,
`tests/unit/` (no Ray), `tests/integration/` (real Ray), `tests/sim/` (simulated tasks,
connections and Operations). Tests import the simulation helpers as `sim.*`
(`pythonpath = ["tests"]` in pytest settings).

## Decisions taken while writing these tasks

Nobody could be asked while writing this file, so these points were decided here:

- Session-reuse logic is split: User Story 1 keeps one `HostSlot` per host on the worker; User
  Story 3 adds the fingerprint comparison, the close of old sessions and the sharing of pools
  between runners.
- `HostSettings` is built in the foundational phase (pure code), so every `TaskCall` carries the
  site from the start. Setting the `ray` attribute on results belongs to User Story 6.
- Multi-node and process-lifetime tests run in a subprocess (`subprocess.run([sys.executable,
  ...])`), so they do not conflict with the session Ray used by the other integration tests.
- The case "machine is not a node of the cluster" (spec story 4, scenario 6) cannot be reproduced
  on one machine, because every process there can reach the local Ray node. Its error message is
  tested at unit level; the end-to-end check belongs in `nornir-sandbox` (plan step 9).
- The 1,000-host and 2,000-host tests (SC-003, SC-004) carry a pytest marker `scale`, so they can
  move to a separate CI job later without lowering the host counts (critique P7). They still run
  in the default `pytest` run.

---

## Phase 1: Setup (shared infrastructure)

**Purpose**: changelog tooling, CI workflow and test layout ([contracts/ci-and-changelog.md](contracts/ci-and-changelog.md), FR-026, FR-027)

- [ ] T001 Add `towncrier` to the `dev` dependency group and the `[tool.towncrier]` configuration (directory `changelog.d`, file `CHANGELOG.md`, start marker, title and issue formats, types added/changed/deprecated/removed/fixed/security in that order) to `pyproject.toml`, as in [contracts/ci-and-changelog.md](contracts/ci-and-changelog.md); add `pythonpath = ["tests"]` and the `scale` marker to `[tool.pytest.ini_options]`; run `uv lock` to update `uv.lock`
- [ ] T002 [P] Create `CHANGELOG.md` with a title and the line `<!-- towncrier release notes start -->`, and create `changelog.d/.gitkeep`
- [ ] T003 [P] Create `.github/workflows/ci.yml` with job `checks` (matrix Python `3.10`/`3.14` × Ray `lowest`/`latest`, `fail-fast: false`, 30-minute timeout, steps 1 to 8 of the contract, `--no-sync` after the Ray selection) and job `changelog` (pull requests only, skipped with label `skip-changelog`, `towncrier check --compare-with origin/${{ github.base_ref }}`), as in [contracts/ci-and-changelog.md](contracts/ci-and-changelog.md)
- [ ] T004 [P] Create the test layout: `tests/unit/__init__.py`, `tests/integration/__init__.py`, `tests/sim/__init__.py`; move `tests/test_package.py` to `tests/unit/test_package.py`

**Checkpoint**: `uv sync --locked`, `uv run ruff check`, `uv run ty check`, `uv run pytest` and `uv run towncrier check` run without error.

---

## Phase 2: Foundational (blocking prerequisites)

**Purpose**: simulation helpers, the session Ray fixture, and the pure modules every story uses (plan steps 2 and 3)

**No user story work starts until this phase is complete.**

### Simulation helpers and Ray fixture

- [ ] T005 [P] Create the `SessionCounter` named Ray actor in `tests/sim/counter.py`: records each session open by host name, returns opens per host, resets between tests (research R16)
- [ ] T006 [P] Create the simulated connection plugin, sync and async variants, in `tests/sim/connection.py`, following the Nornir 3.7.0b1 connection plugin protocols in `nornir/core/plugins/connections.py`: each open is recorded in `SessionCounter`; a host data flag or a helper can mark a session broken so Nornir reopens it
- [ ] T007 [P] Create simulated tasks in `tests/sim/tasks.py`: sync and async tasks that return a value, raise `ValueError("boom")` on chosen hosts, report `PartialResult` progress, run subtasks, call `task.checkpoint()` in a loop, block for a set time (sync `time.sleep`, async `asyncio.sleep`), open a connection through the simulated plugin, count their own calls in `SessionCounter` (to prove no retry), and raise an exception type that cannot be pickled
- [ ] T008 [P] Create the test entry-point writer in `tests/sim/entry_points.py`: writes a `dist-info` directory with `entry_points.txt` for `nornir.plugins.connections` (the simulated connection) and, as placeholders filled in User Story 2, `nornir.plugins.operations` and `nornir.plugins.operation_tasks` (research R16)
- [ ] T009 [P] Create `tests/sim/inventory.py` (build a `Nornir` object with N simulated hosts, groups and defaults, a chosen runner and processors, from dicts) and `tests/sim/compare.py` (compare two `AggregatedResult`s, partial results, stream events and processor event logs host by host, ignoring the `ray` attribute and object identities; a recording processor class that logs every hook call)
- [ ] T010 Create `tests/conftest.py`: session fixture that writes the entry points (T008) into a temporary directory, adds it to `sys.path`, and starts one local Ray with `ray.init(address="local", runtime_env={"env_vars": {"PYTHONPATH": <tests dir>:<entry-point dir>}})`; fixture that resets `SessionCounter`; helper to run a Python script in a subprocess with the same `PYTHONPATH` (depends on T005 to T009)

### Tests for the pure modules (write first, must fail)

- [ ] T011 [P] Unit tests for the error types in `tests/unit/test_errors.py`: each class in [contracts/public-api.md](contracts/public-api.md) "Errors" derives from `NornirRayError`, exposes its attributes, names what failed in its message, survives `pickle` round trip with all attributes; `RunnerSettingsError` is also a `ValueError`; `RayClusterUnreachableError` built with the reason "local machine is not a node" names the address and says the machine must be a node of the cluster (spec story 4, scenario 6)
- [ ] T012 [P] Unit tests for `RunLocation` in `tests/unit/test_results.py`: frozen, fields and types as in `data-model.md` `RunLocation.node_id`, `RunLocation.node_name`, `RunLocation.site`, `RunLocation.worker_id`, picklable
- [ ] T013 [P] Unit tests for `assign` in `tests/unit/test_assignment.py`: same result across calls and processes (run once in a subprocess), each host goes to the highest `blake2b` score, removing a worker moves only its hosts, adding a worker moves only hosts that go to it, empty inputs (`data-model.md` `HostAssignment`, research R4)
- [ ] T014 [P] Unit tests for settings in `tests/unit/test_settings.py`: precedence code, then configuration, then `RAY_ADDRESS` (address only), then default, with `sources` recorded; role defaults (`both` without address, `worker` with one); validation of every constrained field, each error naming field, value and source; unknown option names rejected at creation (code layer) and at merge (configuration layer); a role in code with the address only in configuration is accepted; `HostSettings` reads `ray.site` with group and defaults inheritance, reads `site_key` when set, logs a warning for unknown keys under `ray`
- [ ] T015 [P] Unit tests for the wire types in `tests/unit/test_wire.py`: `TaskCall`, `OperationCall` and the four wire events pickle with `ray.cloudpickle`; exception portability (a picklable exception travels as is; a Nornir exception whose constructor takes other arguments is rebuilt from its payload; an exception that cannot be rebuilt becomes `RemoteTaskError` with type name, message and host); `WireResult` round trip into a Nornir `Result`
- [ ] T016 [P] Unit tests for `detach_host` and `host_fingerprint` in `tests/unit/test_adapter.py`: the copy has no open sessions and keeps name, hostname, platform, credentials, groups, defaults and data; the fingerprint is equal for equal inventory data and differs when any of them changes
- [ ] T017 [P] Boundary test in `tests/unit/test_private_api_boundary.py`: scans every module of `src/nornir_ray/` except `_nornir_adapter.py` and fails on an import of a private Nornir name or a `._name` access on a Nornir object; also checks that each private name used in `_nornir_adapter.py` appears in `dev/knowledge/nornir-private-api.md` (constitution II, FR-024)

### Implementation of the pure modules

- [ ] T018 [P] Implement `NornirRayError` and its seven subclasses with `__reduce__` in `src/nornir_ray/errors.py` (research R14, [contracts/public-api.md](contracts/public-api.md) "Errors")
- [ ] T019 [P] Implement the frozen dataclass `RunLocation` in `src/nornir_ray/results.py`, fields per `data-model.md` `RunLocation.node_id`, `RunLocation.node_name`, `RunLocation.site`, `RunLocation.worker_id`
- [ ] T020 [P] Implement `assign(host_names, worker_ids)` in `src/nornir_ray/assignment.py` per `data-model.md` `HostAssignment` (score is the first 8 bytes of `blake2b(host + "\0" + worker_id)`)
- [ ] T021 [P] Implement `RunnerSettings`, `HostSettings` and the merge of code, configuration, `RAY_ADDRESS` and defaults in `src/nornir_ray/settings.py`, enforcing the rules of `data-model.md` `RunnerSettings.address`, `RunnerSettings.role`, `RunnerSettings.workers_per_node`, `RunnerSettings.hosts_per_worker`, `RunnerSettings.max_abandoned_calls`, `RunnerSettings.per_host_timeout`, `RunnerSettings.timeout`, `RunnerSettings.connect_timeout`, `RunnerSettings.worker_start_timeout`, `RunnerSettings.site_key`, `RunnerSettings.sources` and `HostSettings.site`; the check that roles `server` and `worker` have an address is a separate function called after the merge, not at creation (research R10)
- [ ] T022 Implement `TaskCall`, `OperationCall`, `WirePartial`, `WireSubtaskStarted`, `WireSubtaskCompleted`, `WireFinal`, `WireResult` and the portable exception payload in `src/nornir_ray/wire.py`, with fields per `data-model.md` `TaskCall.call_id` (`uuid4` hex), `TaskCall.host`, `TaskCall.fingerprint`, `TaskCall.site`, `TaskCall.fn`, `TaskCall.params`, `TaskCall.operation`, `TaskCall.asynchronous`, `TaskCall.config` and the `OperationCall` fields (depends on T018, T019)
- [ ] T023 Implement `detach_host(host)` and `host_fingerprint(host)` (`blake2b` of the cloudpickled detached host) in `src/nornir_ray/_nornir_adapter.py` per `data-model.md` `HostSlot.fingerprint` and research R5
- [ ] T024 Update `dev/knowledge/nornir-private-api.md` with the private `Host` attributes used by `detach_host` (`_async_connections`, `_capability_connections`, `_opening`) and what each is for
- [ ] T025 Export `RunLocation` and the error classes from `src/nornir_ray/__init__.py` (`__all__` per [contracts/public-api.md](contracts/public-api.md) "Package exports", without `RayRunner` yet)

**Checkpoint**: `uv run pytest tests/unit` passes; the simulation helpers import; the session Ray fixture starts and stops.

---

## Phase 3: User Story 1 - Run an existing sync task on Ray with no setup (Priority: P1)

**Goal**: with `runner.plugin: ray` and no address, a sync task runs on workers started on the local machine and gives the same results, partial results and events as `ThreadedRunner`; the runner starts Ray when needed and stops it at exit or on `close()`.

**Independent test**: run the simulated sync tasks with `ThreadedRunner` and with `RayRunner` in role `both`, and compare host by host; run the lifecycle scripts in subprocesses.

### Tests for User Story 1 (write first, must fail)

- [ ] T026 [P] [US1] Worker protocol test in `tests/integration/test_worker.py`: create a `TaskWorker` directly on the session Ray; `ready()` returns; `run(call)` for a sync task streams `WirePartial` and subtask events in order and exactly one `WireFinal`; a failing task ends with a failed `WireFinal` and no exception from `run`; `status()` and `close()` behave as in [contracts/worker-protocol.md](contracts/worker-protocol.md)
- [ ] T027 [P] [US1] Sync parity test in `tests/integration/test_sync_parity.py`: for each simulated sync task (value, failure on some hosts, partial results, subtasks, checkpoints), `nr.run` with `ThreadedRunner` and with `RayRunner()` give equal results, partial results, failure states and processor events (top-level and subtask hooks) host by host; zero hosts returns an empty result and starts no worker; 200 hosts with `workers_per_node=1, hosts_per_worker=2` all complete and none is dropped (spec story 1, scenario 1; edge cases)
- [ ] T028 [P] [US1] Sync streaming test in `tests/integration/test_streams.py`: `nr.stream` and `nr.submit` on `RayRunner` produce the same events per host as on `ThreadedRunner` (FR-004)
- [ ] T029 [P] [US1] Runner selection test in `tests/integration/test_entry_point.py`: a Nornir configuration with `runner: {plugin: ray, options: {...}}` builds a `RayRunner` with those options; `nr.with_runner(RayRunner(...))` works; `RayRunner(workers_per_node=0)` and `RayRunner(colour=1)` raise `RunnerSettingsError` at creation; creating a runner does not connect to Ray (FR-004, [contracts/public-api.md](contracts/public-api.md) "Behaviour")
- [ ] T030 [P] [US1] Ray lifetime tests in `tests/integration/test_lifecycle.py`, each scenario in a subprocess: with no Ray running, the first run starts a local Ray and it is gone after the process exits; `close()` stops owned Ray, is idempotent, and with two open runners Ray stops only when the last closes; Ray started by the script before the run is used and is still running after `close()`; exit during a run stops owned Ray (spec story 1, scenarios 2 and 3; FR-011; edge cases)

### Implementation for User Story 1

- [ ] T031 [US1] Implement the `TaskWorker` async Ray actor in `src/nornir_ray/worker.py`, sync path only: `ready`, `run` (admission semaphore of `hosts_per_worker`, per-host `asyncio.Lock`, one `HostSlot` per host, thread pool of `hosts_per_worker + max_abandoned_calls` threads running `run.start_host` through a worker-local `RunContext` without deadlines, event stream with `_ProgressCollector`-style partial results and subtask events), `status`, `close`; fields per `data-model.md` `TaskWorker.worker_id`, `TaskWorker.hosts`, `TaskWorker.calls`, `HostSlot.host`, `HostSlot.lock` (research R3, [contracts/worker-protocol.md](contracts/worker-protocol.md))
- [ ] T032 [US1] Implement role `both` in `src/nornir_ray/cluster.py`: use Ray when `ray.is_initialized()` and never stop it; otherwise `ray.init(address="local", include_dashboard=False)`, record ownership, register `atexit` shutdown; count open runners so owned Ray stops when the last one closes; list live nodes with `CPU > 0`; `os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")` before `ray.init` (research R9)
- [ ] T033 [US1] Implement `WorkerPool` in `src/nornir_ray/pool.py`: at the start of a run, fill empty slots on eligible nodes with `TaskWorker.options(num_cpus=0, max_restarts=0, max_task_retries=0, concurrency_groups={"control": 16}, scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False))`, wait for `ready()` up to `worker_start_timeout` (a worker that does not start leaves its slot empty for this run), compute `assign` over live workers, report `total_slots`; worker IDs per `data-model.md` `WorkerId.worker_id` (`"<node_id>/<slot index>"`, slot index in `0 .. workers_per_node - 1`); drop slots of nodes that left (data model "States")
- [ ] T034 [US1] Implement `RemoteTask` for plain tasks in `src/nornir_ray/_nornir_adapter.py`: subclass of Nornir `Task` around `inner`, `params` from `inner.params`, `copy()`, `_resolve_call(host, asynchronous)` that builds the `TaskCall` (detached host, fingerprint, site from `HostSettings`) and sets `self.task` to the relay wrapped with `functools.wraps(inner.task)` (research R2)
- [ ] T035 [US1] Implement the sync relay in `src/nornir_ray/relay.py`: send `run(call)` to the host's worker, wait with `ray.wait([events], timeout=0.2)` and `task.checkpoint()` between waits, yield `PartialResult`s from `WirePartial`, call the run's processors with a stand-in subtask for subtask events (research R12), on `WireFinal` add subtask results to `task.results` and return the rebuilt top result
- [ ] T036 [US1] Implement `RayRunner` in `src/nornir_ray/runner.py`: `__init__` validates code options without connecting; at the first `run`/`execute`, merge settings with `task.nornir.config.runner.options`, connect (T032), fill the pool (T033); `execute` hands `RemoteTask` to `ThreadedRunner(num_workers=total_slots).execute`; `run`; `cancellation_depth = "checkpoint"`, `supports_background = True`, `run_options` from `per_host_timeout` and `timeout`; zero hosts returns an empty result without starting workers; `close()` closes and kills this runner's pool workers when no other open runner shares the pool and releases owned Ray ([contracts/public-api.md](contracts/public-api.md) "`RayRunner`")
- [ ] T037 [US1] Register the entry point `ray = "nornir_ray:RayRunner"` under `[project.entry-points."nornir.plugins.runners"]` in `pyproject.toml` (replacing the commented block) and export `RayRunner` from `src/nornir_ray/__init__.py`
- [ ] T038 [US1] Add the `Task` hooks overridden by `RemoteTask` (`_resolve_call`, `_aresolve_call`, `_check_result`) and what each is for to `dev/knowledge/nornir-private-api.md`

**Checkpoint**: User Story 1 works on its own: `uv run pytest tests/unit tests/integration/test_worker.py tests/integration/test_sync_parity.py tests/integration/test_streams.py tests/integration/test_entry_point.py tests/integration/test_lifecycle.py` passes.

---

## Phase 4: User Story 2 - Run async tasks and Operations on Ray (Priority: P1)

**Goal**: async tasks match `AsyncioRunner`; Operations registered through entry points run the task and input Nornir selects, with the output check on the driver; Operations registered only at runtime fail with `OperationTaskNotOnWorkerError`.

**Independent test**: run simulated async tasks and Operations with `AsyncioRunner`/`ThreadedRunner` and with `RayRunner`, and compare host by host.

### Tests for User Story 2 (write first, must fail)

- [ ] T039 [P] [US2] Async parity test in `tests/integration/test_async_parity.py`: for each simulated async task, `await nr.arun` with `AsyncioRunner` and with `RayRunner` give equal results, partial results, failure states and processor events; `nr.astream` and `nr.asubmit` events match; a worker runs sync and async calls at the same time within `hosts_per_worker` (spec story 2, scenario 1; FR-002, FR-004, FR-012)
- [ ] T040 [P] [US2] Create the simulated Operations in `tests/sim/operations.py` (one Operation with a sync and an async platform task, an input builder, an output check that passes and one that replaces the result) and fill the `nornir.plugins.operations` and `nornir.plugins.operation_tasks` entries written by `tests/sim/entry_points.py`
- [ ] T041 [US2] Operations test in `tests/integration/test_operations.py`: `nr.run_operation` and `nr.arun_operation` on `RayRunner` match the built-in runners host by host, including the selected task and input per platform and the output check; selection errors (`OperationNotRegisteredError`, `SyncTaskOnAsyncRunError`, `AsyncTaskOnSyncRunError`, `OperationInputError`) are recorded as with the built-in runners; a task registered only with `OperationRegistry.register(...)` in the test process, for a platform no entry point covers, fails those hosts with `OperationTaskNotOnWorkerError` whose message says the task must be registered through an entry point (spec story 2, scenarios 2 and 3; FR-003) (depends on T040)

### Implementation for User Story 2

- [ ] T042 [US2] Add the async path to `TaskWorker` in `src/nornir_ray/worker.py`: async calls run `run.astart_host(task, host)` on the actor's event loop under the same admission semaphore as sync calls
- [ ] T043 [US2] Implement the async relay in `src/nornir_ray/relay.py`: consume the worker's stream with `async for`, relay partial results and subtask events, return the rebuilt top result on `WireFinal`
- [ ] T044 [US2] Implement `arun` and `aexecute` in `src/nornir_ray/runner.py`, handing `RemoteTask` to `AsyncioRunner(num_workers=total_slots).aexecute`, with the same first-run setup as the sync path
- [ ] T045 [US2] Extend `RemoteTask` in `src/nornir_ray/_nornir_adapter.py` for Operations: `_resolve_call` and `_aresolve_call` call the same method on `inner` so Nornir selects the task and builds the input on the driver, then build an `OperationCall` per `data-model.md` `OperationCall` (`operation`, `platform`, `connection`, `task_qualname`, `input`); `_check_result` sets `inner.host` and returns `inner._check_result(result)` (research R2)
- [ ] T046 [US2] Add the Operation lookup to `TaskWorker.run` in `src/nornir_ray/worker.py`: find the task in the worker's `OperationRegistry` by Operation and platform; when it is missing or its qualified name differs from `task_qualname`, end the call with a `WireFinal` holding `OperationTaskNotOnWorkerError`
- [ ] T047 [US2] Add `nornir.core.operations._OperationTask` and its `operation` and `connection` attributes to `dev/knowledge/nornir-private-api.md`

**Checkpoint**: User Stories 1 and 2 both pass their tests.

---

## Phase 5: User Story 3 - Keep device sessions open between runs (Priority: P2)

**Goal**: in one process, later runs reuse the sessions the first run opened; a broken session or changed inventory data reopens the session for that host only; each node runs `workers_per_node` worker processes whatever the number of hosts.

**Independent test**: run two tasks in a row against simulated hosts and read the opens per host from `SessionCounter`.

### Tests for User Story 3 (write first, must fail)

- [ ] T048 [P] [US3] Session tests in `tests/integration/test_sessions.py`: a second run opens zero sessions; a host whose session is marked broken reopens only that host; a host whose inventory data changed between runs reopens only that host and its old session is closed; each host keeps the same `worker_id` across runs; a new `RayRunner` with the same pool settings, or `nr.with_runner`, reuses the sessions; the number of `TaskWorker` actors equals `workers_per_node` (spec story 3; FR-013, FR-014; research R5, R15)
- [ ] T049 [P] [US3] Concurrent runs test in `tests/integration/test_concurrent_runs.py`: two runs started at the same time on the same hosts never use one host's session at the same time (the simulated connection records overlapping use), and both complete (edge cases)
- [ ] T050 [P] [US3] Scale tests marked `scale` in `tests/integration/test_scale.py`: 1,000 simulated hosts, second run opens zero sessions (SC-003); 2,000 simulated hosts complete with exactly `workers_per_node` `TaskWorker` actors on the node (SC-004)

### Implementation for User Story 3

- [ ] T051 [US3] Add session reuse to `TaskWorker.run` in `src/nornir_ray/worker.py`: reuse the kept `HostSlot` when `data-model.md` `HostSlot.fingerprint` matches `TaskCall.fingerprint`; otherwise close the old host's sessions with `Host.close_connections()` / `aclose_connections()` and keep the new host
- [ ] T052 [US3] Add the process-wide pool registry to `src/nornir_ray/cluster.py`: runners with the same `workers_per_node`, `hosts_per_worker` and `max_abandoned_calls` share one `WorkerPool`; the pool is released when its last runner closes (research R15)

**Checkpoint**: User Stories 1 to 3 pass their tests.

---

## Phase 6: User Story 4 - Run on a production cluster (Priority: P2)

**Goal**: roles `server` and `worker` connect to the cluster at the given address and place workers on the right nodes; an unreachable cluster fails before any host starts, names the address and never falls back to local Ray; a missing address fails before any host starts.

**Independent test**: start a multi-node `ray.cluster_utils.Cluster` in a subprocess, run in each role, check where each host ran; point the runner at an address where nothing listens.

### Tests for User Story 4 (write first, must fail)

- [ ] T053 [P] [US4] Settings merge test in `tests/integration/test_settings_merge.py`: a role in code with the address only in the Nornir configuration runs; role `server` with no address in code, configuration or `RAY_ADDRESS` raises `RunnerSettingsError` saying an address is required, before any host starts; an unknown option in the configuration raises `RunnerSettingsError` at the first run; code beats configuration beats `RAY_ADDRESS` beats default for `address` and `workers_per_node`; Ray already initialized with another address raises `RunnerSettingsError` (spec story 4, scenarios 4 and 5; FR-007, FR-009)
- [ ] T054 [P] [US4] Role tests in `tests/integration/test_roles.py`, each in a subprocess with its own `ray.cluster_utils.Cluster` of a head node and two worker nodes, the driver connected to it: role `server` runs no host on the driver's node and no worker there; role `worker` may place workers on the driver's node; role `server` on a cluster whose only node with CPUs is the driver's raises `NoWorkerNodeError` before any host starts; no local Ray is started in either role (spec story 4, scenarios 1 and 2; FR-008)
- [ ] T055 [P] [US4] Unreachable cluster tests in `tests/integration/test_unreachable.py`, in subprocesses: address `127.0.0.1:1` raises `RayClusterUnreachableError` naming the address within 30 seconds, no task runs and no Ray process is started; a plain TCP listener that is not Ray raises the same error within `connect_timeout` plus a margin (spec story 4, scenario 3; FR-010; SC-006; plan "Risks")

### Implementation for User Story 4

- [ ] T056 [US4] Implement roles `server` and `worker` in `src/nornir_ray/cluster.py`: TCP check of the address within `connect_timeout`, then `ray.init(address=address)` in a helper thread joined with the same timeout; any failure or timeout raises `RayClusterUnreachableError` naming the address, with the "must be a node of the cluster" reason when Ray reports no local node; no fallback to local Ray; `RunnerSettingsError` when Ray is already initialized with another address (research R9, constitution IV)
- [ ] T057 [US4] Add node eligibility per role to `src/nornir_ray/cluster.py` and `src/nornir_ray/pool.py`: live nodes with `CPU > 0`, excluding the driver's node (`ray.get_runtime_context().get_node_id()`) in role `server`; `NoWorkerNodeError(role, address)` before any host starts when none qualifies
- [ ] T058 [US4] Call the address-required check (T021) in `src/nornir_ray/runner.py` after the configuration is merged at the first run, before connecting and before any host starts

**Checkpoint**: User Stories 1 to 4 pass their tests.

---

## Phase 7: User Story 5 - Clear failures, cancellation and deadlines (Priority: P2)

**Goal**: each failure affects only its host and names it; a dead worker fails its hosts with `WorkerDiedError`; cancellation keeps workers and sessions; a sync host past its deadline is abandoned and reopens its session next run; an unsendable task fails the run before any host starts; nothing is retried.

**Independent test**: inject each failure type into simulated tasks and check each host's result and the opens and calls counted by `SessionCounter`.

### Tests for User Story 5 (write first, must fail)

- [ ] T059 [P] [US5] Task failure test in `tests/integration/test_failures.py`: `ValueError("boom")` on one host gives that host a `ValueError` with message `boom` and other hosts succeed, as with `ThreadedRunner` and `AsyncioRunner`; an exception that cannot be pickled reaches the driver as `RemoteTaskError` with the original type name, message and host (spec story 5, scenario 1; FR-015, FR-021; edge cases)
- [ ] T060 [P] [US5] Worker death test in `tests/integration/test_worker_death.py`: killing one `TaskWorker` process during a long task fails each host it served with `WorkerDiedError` naming host, node and worker; other hosts succeed; each task ran once per host (call counter); the slot stays empty for the rest of the run and is filled at the start of the next run (spec story 5, scenario 2; FR-016, FR-017)
- [ ] T061 [P] [US5] Cancellation test in `tests/integration/test_cancellation.py`: `handle = nr.submit(task)` then `handle.cancel()` stops sync hosts at their next checkpoint with the same recorded subtask results as `ThreadedRunner`; `nr.asubmit` cancel stops async hosts at the awaited call as `AsyncioRunner` does; the next run opens no new session and uses the same workers (spec story 5, scenario 3; FR-018; research R6)
- [ ] T062 [P] [US5] Deadline test in `tests/integration/test_deadlines.py`: `per_host_timeout=1` with a sync task blocked 10 s on one host fails that host with `TaskTimeoutError` after about 1 s; other hosts on the same worker complete; the blocked call's later output is not recorded; the next run opens a new session for that host only; an async task past its deadline fails with `TaskTimeoutError` and keeps its session; `timeout` for the whole run behaves as with the built-in runners (spec story 5, scenarios 4 and 6; FR-019)
- [ ] T063 [P] [US5] Worker replacement test in `tests/integration/test_worker_replacement.py`: with `max_abandoned_calls=1`, after two abandoned sync calls on one worker, the worker is replaced at the start of the next run, not during the run in progress; its hosts open new sessions; a worker with a call still in flight is kept until a later run (FR-016, FR-019; edge cases)
- [ ] T064 [P] [US5] Unsendable task test in `tests/integration/test_unsendable.py`: a `threading.Lock` in the task parameters raises `TaskNotSerializableError` naming the task and the reason before any host starts (call counter zero); a task function defined in `__main__` of a script run in a subprocess runs by value; an Operation whose per-host input cannot be serialized fails that host only with `TaskNotSerializableError` (spec story 5, scenario 5; FR-020, FR-025; research R11)

### Implementation for User Story 5

- [ ] T065 [US5] Map worker death in `src/nornir_ray/relay.py` and `src/nornir_ray/pool.py`: `RayActorError`, `ActorDiedError` or `ActorUnavailableError` on a call's stream records `WorkerDiedError(host, node, worker_id, reason)` for that host and marks the slot dead; a dead slot is refilled only at the start of a later run (data model "States")
- [ ] T066 [US5] Implement cancellation: `TaskWorker.cancel(call_id)` in the `control` group in `src/nornir_ray/worker.py` (cancels the local run, and the asyncio task for an async call; unknown `call_id` has no effect); in `src/nornir_ray/relay.py` and `src/nornir_ray/runner.py` register a cancel callback with `run.add_cancel_callback` that sends `cancel` for every running call; the sync relay waits for the final result after `TaskCancelledError`; the async relay on `asyncio.CancelledError` sends `cancel`, waits up to 5 s (shielded) for the final result to copy completed subtask results, then re-raises (research R6)
- [ ] T067 [US5] Implement abandon: on `TaskTimeoutError` the sync relay in `src/nornir_ray/relay.py` sends `abandon(call_id)` and returns; `TaskWorker.abandon` in `src/nornir_ray/worker.py` cancels the local run, marks the call abandoned so `run` ends without `WireFinal`, drops the host's slot, counts the call in `data-model.md` `TaskWorker.abandoned_running` until its thread returns, then closes the old host's sessions; an async deadline goes through the cancellation path (research R7)
- [ ] T068 [US5] Add worker retirement to `src/nornir_ray/pool.py`: at the start of each run read `status()` of each worker and kill and refill a worker whose `abandoned_running` is above `data-model.md` `RunnerSettings.max_abandoned_calls` and which has no call in flight from this process; never during a run
- [ ] T069 [US5] Add the serialization check in `src/nornir_ray/runner.py`: before any host starts, serialize the task function and parameters (and an Operation input shared by all hosts) with `ray.cloudpickle`, raising `TaskNotSerializableError(task_name, reason)` on failure; in `src/nornir_ray/_nornir_adapter.py` check each per-host Operation input at host start and fail only that host with the same error (research R11, `data-model.md` `TaskCall.params`)

**Checkpoint**: User Stories 1 to 5 pass their tests.

---

## Phase 8: User Story 6 - See where each host ran (Priority: P3)

**Goal**: each host's top-level final result produced by a worker has a `ray` attribute naming the node, site and worker.

**Independent test**: run a task and read `result[host][0].ray` for each host.

### Tests for User Story 6 (write first, must fail)

- [ ] T070 [P] [US6] Location test in `tests/integration/test_location.py`: `result[host][0].ray` is a `RunLocation` with the node ID and name of the node that ran the host, the site from `ray.site` (inherited from a group and from defaults), the site from another data key with `site_key`, `None` for a host with no site, and a `worker_id` of the form `<node_id>/<n>`; subtask results have no `ray` attribute; results recorded without a worker result (deadline, worker died, cancelled before start) have none; an Operation output check that replaces the result keeps `ray` (spec story 6; FR-023; research R13)

### Implementation for User Story 6

- [ ] T071 [US6] Set `result.ray` from `WireFinal.location` on the top-level result in the sync and async relays in `src/nornir_ray/relay.py`, and fill the location on the worker in `src/nornir_ray/worker.py` from the actor's node and `TaskCall.site` (`data-model.md` `RunLocation.node_id`, `RunLocation.node_name`, `RunLocation.site`, `RunLocation.worker_id`)
- [ ] T072 [US6] Copy the `ray` attribute to the new result when an Operation's output check replaces it, in `RemoteTask._check_result` in `src/nornir_ray/_nornir_adapter.py`

**Checkpoint**: all user stories pass their tests.

---

## Phase 9: Polish and cross-cutting work

**Purpose**: changelog fragment, README, private-code list, full checks and the hand validation from [quickstart.md](quickstart.md)

- [ ] T073 [P] Create the changelog fragment `changelog.d/+ray-runner.added.md` with the text from [contracts/ci-and-changelog.md](contracts/ci-and-changelog.md) "Files"; no performance statement (constitution VI)
- [ ] T074 [P] Rewrite `README.md`: installation, selecting the runner in configuration and in code, every runner option with its default and the precedence order, the inventory key `ray` and `site_key`, roles `both`, `server` and `worker`, and the `ray` result attribute; state that workers need the same Python packages as the driver; that in roles `server` and `worker` the machine must be a node of the cluster; that host credentials and the Nornir configuration travel inside the Ray cluster, treated as a trusted boundary; that Operation tasks must be registered through entry points; that a host's deadline runs while it waits for a busy worker; that deadlines set only in the Nornir configuration are not read for a runner created in code; and the error types ([contracts/public-api.md](contracts/public-api.md) "Documentation obligations", plan step 10). No performance statement (constitution VI)
- [ ] T075 [P] Check `dev/knowledge/nornir-private-api.md` against `src/nornir_ray/_nornir_adapter.py`: every private Nornir name used is listed with its purpose; record whether the private Ray parameters of the prototype (`_node_ip_address`, `_actor_id`) were needed (they are not used by this plan)
- [ ] T076 Run `uv run ruff check`, `uv run ruff format --check`, `uv run ty check` and `uv run pytest` and fix every failure in the files it reports
- [ ] T077 Run the [quickstart.md](quickstart.md) scenarios that work on one machine (1, 2, 3 and 5, and scenario 4 steps 3 and 4) and fix any difference from the expected outcome in the module it points to

---

## Dependencies and execution order

### Phase dependencies

- Setup (Phase 1): no dependency.
- Foundational (Phase 2): depends on Setup; blocks every user story.
- User Story 1 (Phase 3): depends on Foundational. It builds the worker, pool, relay and runner that every later story extends.
- User Story 2 (Phase 4): depends on User Story 1 (extends `worker.py`, `relay.py`, `runner.py`, `_nornir_adapter.py`).
- User Story 3 (Phase 5): depends on User Story 1.
- User Story 4 (Phase 6): depends on User Story 1.
- User Story 5 (Phase 7): depends on User Story 1; its async cancellation and async deadline tests also need User Story 2; its per-host Operation input test needs User Story 2.
- User Story 6 (Phase 8): depends on User Story 1; its Operation case needs User Story 2.
- Polish (Phase 9): depends on every story.

### Story order

User Story 1 → User Story 2 → then User Stories 3, 4, 5 and 6 in any order. Stories 3, 4 and 6 touch different parts of `worker.py`, `cluster.py` and `relay.py`; when two of them run at the same time, coordinate edits to the same file.

### Within each story

- Test tasks first; each test fails before its implementation task starts (constitution III).
- Worker before pool, pool before runner, adapter before relay.
- The story's checkpoint passes before the story counts as done.

### Parallel opportunities

- Setup: T002, T003, T004 together after T001.
- Foundational: T005 to T009 together; T011 to T017 together; T018 to T021 together.
- Each story: all test tasks marked [P] together.
- After User Story 2: test tasks of User Stories 3, 4, 5 and 6 can be written in parallel, since they are separate files.

---

## Parallel example: User Story 1

```bash
# Write the failing tests of User Story 1 together:
Task: "Worker protocol test in tests/integration/test_worker.py"
Task: "Sync parity test in tests/integration/test_sync_parity.py"
Task: "Sync streaming test in tests/integration/test_streams.py"
Task: "Runner selection test in tests/integration/test_entry_point.py"
Task: "Ray lifetime tests in tests/integration/test_lifecycle.py"
```

## Parallel example: User Story 5

```bash
Task: "Task failure test in tests/integration/test_failures.py"
Task: "Worker death test in tests/integration/test_worker_death.py"
Task: "Cancellation test in tests/integration/test_cancellation.py"
Task: "Deadline test in tests/integration/test_deadlines.py"
Task: "Worker replacement test in tests/integration/test_worker_replacement.py"
Task: "Unsendable task test in tests/integration/test_unsendable.py"
```

---

## Implementation strategy

### First deliverable: User Story 1

1. Phase 1, Setup.
2. Phase 2, Foundational.
3. Phase 3, User Story 1.
4. Stop and run the User Story 1 checkpoint: an existing sync script runs with `runner.plugin: ray` and gives the same results as `ThreadedRunner`.

### Adding stories one at a time

1. User Story 2: async tasks and Operations, which completes Nornir compatibility (both P1 stories).
2. User Story 3: sessions kept between runs.
3. User Story 4: production cluster roles.
4. User Story 5: failures, cancellation and deadlines.
5. User Story 6: the `ray` attribute.
6. Phase 9, then the full check run.

Each story ends with its checkpoint passing and the earlier stories' tests still passing.

---

## Notes

- [P] tasks change different files and do not depend on unfinished tasks.
- Commit after each task or group of tasks; do not push and do not open a pull request.
- Private Nornir names stay in `src/nornir_ray/_nornir_adapter.py`; `tests/unit/test_private_api_boundary.py` enforces this.
- No code comment, README text or changelog text states a performance figure (constitution VI).
