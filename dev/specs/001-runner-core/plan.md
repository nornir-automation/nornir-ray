# Implementation Plan: Ray runner core

**Branch**: `001-runner-core` | **Date**: 2026-11-29 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/001-runner-core/spec.md`

## Summary

Engineers who run Nornir tasks with the threaded or asyncio runner switch to the runner
`ray` by changing one configuration line, and get the same results while the tasks run on a
Ray cluster and device sessions stay open between runs.

Technical approach, decided in [research.md](research.md):

- `RayRunner` hands a driver-side stand-in task to Nornir's own public `ThreadedRunner`
  (sync) or `AsyncioRunner` (async), so Nornir core records results, partial results,
  cancellation and deadlines (R1).
- The stand-in task, in the one adapter module that may touch private Nornir code, resolves
  Operations on the driver, sends a call to the host's worker and relays the worker's
  events back (R2, R12).
- Each node runs a pool of `TaskWorker` Ray actors (default 4). Each serves many hosts: sync
  tasks in a thread pool, async tasks on its event loop, and keeps each host's `Host`
  object, so sessions stay open (R3, R5).
- Hosts go to workers by rendezvous hashing (R4).
- Cancellation keeps sessions; a sync call past its deadline is abandoned and its host's
  session reopened; a worker with too many abandoned calls is replaced between runs (R6, R7).
- Roles `both`, `server` and `worker` decide whether Ray is started locally and which nodes
  run workers; a configured cluster that cannot be reached fails the run (R9). In roles
  `server` and `worker` the engineer's machine must already be a node of the cluster; the
  runner starts no Ray node there, and the error says so when the local node is missing.
- The repository gains a GitHub Actions CI workflow and towncrier (R17).

## Technical Context

**Language/Version**: Python 3.10 to 3.14 (`requires-python = ">=3.10,<3.15"`)

**Primary Dependencies**: `nornir==3.7.0b1` (exact pin), `ray>=2.60.1,<3`. No new runtime
dependency; `ray.cloudpickle` comes with Ray. Dev group adds `towncrier`.

**Storage**: N/A (state lives in the driver process and in the worker actors)

**Testing**: pytest on a real local Ray with simulated tasks and simulated connections;
`ray.cluster_utils.Cluster` for multi-node cases; subprocesses for Ray start/stop and process
exit (R16). Lint: ruff (120 columns). Types: ty.

**Target Platform**: Linux and macOS, wherever Ray 2.60+ runs; production on a Ray cluster
the user runs.

**Project Type**: Library (Nornir runner plugin), single package `src/nornir_ray/`.

**Performance Goals**: none claimed (principle VI). Scale targets from the spec: SC-003
(1,000 hosts, second run opens zero sessions), SC-004 (2,000 hosts with a fixed number of
worker processes). Benchmarks are feature `003-benchmark-and-docs`.

**Constraints**: results and events identical to the built-in runners apart from the `ray`
attribute (principle I); private Nornir code only in `_nornir_adapter.py` (principle II); no
retries and no restarts (principle V); unreachable cluster fails within 30 s (SC-006).

**Scale/Scope**: thousands of hosts per run (ADR 0001); worker processes per node fixed by
`workers_per_node`.

All points that were open are decided in [research.md](research.md); none is left as
"needs clarification". The defaults the spec left to the plan are in research R8:
`hosts_per_worker` = 16 (sync thread pool size per worker), `max_abandoned_calls` = 4,
`connect_timeout` = 10 s, `worker_start_timeout` = 60 s.

## Constitution Check

*GATE: checked before Phase 0 and again after Phase 1.*

| Principle | Check | Result |
|-----------|-------|--------|
| I. Tasks run unchanged | Sync, async and Operations run through Nornir's own runners on the driver (R1, R2); subtask processor events are relayed (R12); parity tests compare with `ThreadedRunner` and `AsyncioRunner` (R16) | Pass, with the known differences listed under Complexity Tracking |
| II. Public Nornir API first | Private uses confined to `src/nornir_ray/_nornir_adapter.py`: `Host._async_connections`, `_capability_connections`, `_opening` (detach a host); overriding `Task._resolve_call`, `_aresolve_call`, `_check_result`; `nornir.core.operations._OperationTask` and its `operation`, `connection` attributes. Each is listed in `dev/knowledge/nornir-private-api.md` as part of the work | Pass |
| III. Test first, on a real Ray | Every task in `tasks.md` starts with a failing test; tests use a real local Ray, simulated connections through entry points, no Ray mocks; no device tests | Pass |
| IV. The user runs the production cluster | No provisioning; `server`/`worker` connect to the user's address; `RayClusterUnreachableError` and no fallback (R9) | Pass |
| V. Clear failures for each host | Per-host errors name host and node/worker/task (R14); actors created with `max_restarts=0`, `max_task_retries=0`; no retry (R3, R7) | Pass. Filling an empty worker slot at the start of a later run is pool sizing, not a restart (R3, data model) |
| VI. Measured claims only | No performance statement in code, docs or changelog; defaults justified without speed claims (R8) | Pass |
| VII. Strict quality checks | ruff 120, ty, Python 3.10+, exact Nornir pin kept, towncrier fragment added (R17) | Pass |
| Technology constraints | Package, entry point `ray`, settings sources and precedence, credentials documented as travelling inside the trusted cluster (README) | Pass |
| Development workflow | CI on Python 3.10 and 3.14 × lowest and latest Ray (contracts/ci-and-changelog.md) | Pass |

Re-check after Phase 1 design: unchanged. The design adds no runtime dependency, no private
Nornir use outside the adapter, and no performance claim.

## Project Structure

### Documentation (this feature)

```text
specs/001-runner-core/
├── plan.md                         # This file
├── research.md                     # Decisions R1 to R18
├── data-model.md                   # Entities, fields, state changes
├── quickstart.md                   # Validation scenarios
├── contracts/
│   ├── public-api.md               # RayRunner, options, RunLocation, errors
│   ├── worker-protocol.md          # Driver to TaskWorker calls and events
│   └── ci-and-changelog.md         # GitHub Actions matrix, towncrier
├── checklists/requirements.md
└── tasks.md                        # Written by /speckit-tasks
```

### Source code (repository root)

```text
src/nornir_ray/
├── __init__.py            # Exports RayRunner, RunLocation, errors, __version__
├── runner.py              # RayRunner: settings at first run, execute/aexecute through
│                          # ThreadedRunner/AsyncioRunner, cancel callbacks, close()
├── settings.py            # RunnerSettings, HostSettings, merge of code/config/env/defaults
├── cluster.py             # Connect to Ray per role, ownership and shutdown, eligible nodes,
│                          # process-wide registry of pools
├── pool.py                # WorkerPool: fill, replace, drop slots; status; in-flight counts
├── assignment.py          # Rendezvous hashing (pure function)
├── worker.py              # TaskWorker Ray actor, HostSlot, local RunContext, event stream
├── relay.py               # Sync and async relay functions run inside RemoteTask
├── wire.py                # TaskCall, OperationCall, wire events, portable exceptions
├── results.py             # RunLocation
├── errors.py              # NornirRayError and subclasses
└── _nornir_adapter.py     # The only module touching private Nornir code: detach_host,
                           # RemoteTask, Operation inspection

tests/
├── conftest.py            # Session Ray fixture with runtime_env (PYTHONPATH, env vars)
├── sim/                   # Simulated tasks, simulated connection plugin, SessionCounter
│                          # actor, test entry-point dist-info writer, Operation fixtures
├── unit/                  # No Ray: assignment, settings, wire, errors
└── integration/           # Real Ray: parity sync/async/streams, operations, sessions,
                           # roles (multi-node Cluster), failures, deadlines, cancellation,
                           # location, lifecycle (subprocess)

.github/workflows/ci.yml   # checks matrix and changelog job
changelog.d/               # towncrier fragments, incl. +ray-runner.added.md
CHANGELOG.md
pyproject.toml             # entry point, towncrier config, dev group
README.md                  # usage, packages on workers, trusted cluster, entry-point Operations
dev/knowledge/nornir-private-api.md   # updated with each private use
```

**Structure decision**: one library package under `src/nornir_ray/`, tests split into unit
(no Ray) and integration (real Ray). Module boundaries follow the entities in
[data-model.md](data-model.md); `_nornir_adapter.py` is the only module that imports or
touches private Nornir names, which a test checks by scanning the other modules' source for
`._` accesses on Nornir objects and imports of private Nornir names.

## Implementation order

Each step starts with failing tests (principle III).

1. Repository setup: entry point, dev group (`towncrier`), towncrier config, `CHANGELOG.md`,
   `changelog.d/`, CI workflow. Tests: the entry point resolves `ray` to `RayRunner`.
2. Pure modules: `errors.py`, `results.py`, `assignment.py`, `settings.py`, `wire.py`
   (unit tests: hashing stability and minimal moves; precedence code > config > env >
   default; address required; exception portability, including an exception that cannot
   be rebuilt).
3. `_nornir_adapter.py`: `detach_host`, `RemoteTask` for plain tasks; update
   `dev/knowledge/nornir-private-api.md`.
4. `worker.py` and `pool.py` with role `both` on the test Ray: sync path; parity tests with
   `ThreadedRunner` (results, partials, failures, stream events, processor events).
5. Async path and async parity with `AsyncioRunner`.
6. Operations: driver resolution, worker registry lookup, output check, runtime-only
   registration error.
7. Sessions: reuse across runs, broken session, inventory change, concurrent runs on one
   host, 1,000 and 2,000 simulated hosts (SC-003, SC-004).
8. Failures: task exception, worker death, cancellation (sync and async), deadline and
   abandon, worker replacement, unsendable task.
9. `cluster.py` roles with `ray.cluster_utils.Cluster`: `server`, `worker`, unreachable
   address within 30 s, no fallback; missing-address check after the configuration is
   merged (role in code, address in configuration accepted); lifecycle in subprocesses
   (start, `close()`, exit, Ray started by the user left running). The case of a machine
   that is not a node of the cluster is tested if Ray lets a test reproduce it; otherwise
   it is checked in `nornir-sandbox`.
10. `ray` attribute on results; changelog fragment; README, which states: workers need the
    same packages as the driver; in roles `server` and `worker` the machine must be a node of
    the cluster; host credentials and the Nornir configuration travel inside the trusted
    cluster; Operation tasks must be registered through entry points; a host's deadline runs
    while it waits for a busy worker; deadlines set only in the Nornir configuration are not
    read for a runner created in code.

## Risks

- **Nornir pre-release changes**: the hooks overridden in `RemoteTask` are private and may
  change before 3.7.0 final. Mitigation: exact pin; one adapter module; the list in
  `dev/knowledge/nornir-private-api.md`.
- **Driver polling at large in-flight counts**: each sync relay waits with
  `ray.wait(timeout=0.2)`. With many nodes the driver runs many such threads. No figure is
  claimed; feature 003 measures it. A single relay thread multiplexing all calls is the
  fallback design if measurements show a problem.
- **`ray.init` blocking on an address that accepts TCP but is not Ray**: bounded by the
  helper thread and `connect_timeout` (R9); the helper thread may stay alive in the
  background after the error. A test covers it with a plain TCP listener.
- **Engineer's machine not a node of the cluster**: `ray.init(address=...)` without Ray
  Client needs a local Ray node. Mitigation: FR-010 makes this an explicit failure before any
  host starts, with an error and README text that say the machine must be a node.
- **Driver node IP on multi-homed machines**: the prototype needed the private
  `ray.init(_node_ip_address=...)` in its lab. This plan does not use it (R9); if the lab
  in `nornir-sandbox` shows the problem again, a later decision adds it.
- **Ray 2.60.1 wheels on Python 3.10 and 3.14**: the `lowest` CI cells depend on them; if a
  wheel is missing, the lower bound must be raised by an ADR.

## Complexity Tracking

No constitution principle is violated. These known differences from the built-in runners
are recorded so reviewers can check them against principle I:

| Difference | Why needed | Simpler alternative rejected because |
|------------|-----------|-------------------------------------|
| Processors receive a `RemoteTask` whose `task` is a wrapper (same `__name__`, `__qualname__`, `__wrapped__`) rather than the user's function | The function must run on the worker; the driver runs the relay in its place | Running the user's function on the driver defeats the runner |
| Subtask processor hooks receive a stand-in subtask and fire when the relay receives the event, not while the subtask runs (R12) | Subtasks run in another process | Not relaying them would drop events that `ThreadedRunner` delivers |
| Results recorded without a worker result have no `ray` attribute (R13) | Nornir builds those results itself | Adding the attribute would need more private Nornir code |
| With rendezvous hashing, a host can wait at a busy worker after its deadline started (R1) | Reusing Nornir's runners starts the deadline when the driver starts the host | A coordinator of our own would duplicate private Nornir logic; balanced placement is a later feature |
| `cancellation_depth` is `"checkpoint"` for both paths, while the async path interrupts at the awaited call | The protocol allows one value per runner | Two runner classes would break "one runner named `ray`" (FR-004) |

## Decisions to confirm

Taken without a reviewer during planning; listed in [research.md](research.md):

- R10: role defaults to `worker` when an address is set and no role is given. Confirmed by
  the critique and recorded in spec FR-009.
- R10: a role set in code with the address only in the configuration is accepted. The
  missing-address check runs at the first run, after the configuration is merged and before
  any host starts (spec story 4, scenario 4), not at creation. This replaces the earlier
  rejection at creation.
- R11: functions defined in `__main__` are serialized by value, as Ray does, rather than
  refused. Confirmed by the critique and recorded in spec FR-025.
- FR-016: refilling an empty or retired worker slot at the start of a later run is allowed;
  replacing or restarting a worker during a run is not (spec FR-016, constitution V).
