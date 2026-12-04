# Ray runner architecture

## Overview

How `RayRunner` runs one host's task on a Ray worker and records the result on the driver: the
stand-in task, the call sent to the worker, host assignment, session reuse, subtask events,
changes to `host.data`, the `ray` result attribute and how errors travel. Cancellation and
deadlines are in [cancellation-and-deadlines.md](cancellation-and-deadlines.md); settings, roles
and Ray ownership are in [settings-and-roles.md](settings-and-roles.md).

<!-- Extracted from dev/specs/001-runner-core on 2026-12-02 -->

Sources: research R1 to R5 and R11 to R14, `data-model.md` and `contracts/worker-protocol.md`
of [`dev/specs/001-runner-core`](../specs/001-runner-core/), and the module docstrings of
`src/nornir_ray/`.

## Modules

| Module | Holds |
|--------|-------|
| `runner.py` | `RayRunner`: hands the stand-in task to Nornir's runners; first-run setup |
| `_nornir_adapter.py` | Every use of private Nornir code: `RemoteTask`, `detach_host`, the host fingerprint, subtask stand-ins |
| `relay.py` | The sync and async relay functions that run on the driver in place of the user's task |
| `wire.py` | Picklable types sent between the driver and the workers |
| `worker.py` | `TaskWorker`, the Ray actor |
| `pool.py` | `WorkerPool`: the workers of each node, host placement, worker replacement |
| `assignment.py` | Rendezvous hashing |
| `cluster.py` | Ray connection, Ray ownership, the process-wide registry of pools |
| `settings.py` | Settings sources, validation and merge |
| `results.py`, `errors.py` | The `ray` attribute and the error classes |

## One run, step by step

1. The first run merges the settings, connects to Ray, and takes the worker pool shared by the
   runners of the process with the same pool settings (ADR 0007).
2. Each run checks that the task can be serialized (ADR 0006), fills the empty worker slots,
   retires workers with too many abandoned calls, and assigns each host to a worker.
3. `RayRunner.execute` hands a `RemoteTask` to `ThreadedRunner(num_workers=total_slots)`;
   `aexecute` hands it to `AsyncioRunner`. Nornir core records each host (ADR 0003).
4. For each host, the `RemoteTask` resolves the call on the driver (for an Operation, selects
   the task and builds the input, ADR 0004) and runs the relay function.
5. The relay sends a `TaskCall` to the host's worker and turns the worker's stream of wire
   events into partial results, subtask processor events and the final result.

## The stand-in task (`RemoteTask`)

`RemoteTask` subclasses Nornir's `Task` and wraps a copy of the user's task (`inner`). It
overrides:

- `_resolve_call` and `_aresolve_call`: call the same method on `inner`, then build the call for
  the worker and set `self.task` to the relay function;
- `_check_result`: runs `inner._check_result` on the rebuilt result, so an Operation's output
  check runs on the driver. When the check replaces the result, the `ray` attribute is copied;
- `copy()`: returns a new `RemoteTask` around `inner.copy()`.

`self.params` is `inner.params`, and the relay function is wrapped with
`functools.wraps(inner.task)`, so processors see the same task name and parameters.

## The call to the worker

`TaskCall` holds a call identity (`uuid4` hex), a copy of the host without its sessions
(`detach_host`), the fingerprint of that copy, the host's site, the task function and its
parameters (or an `OperationCall` for an Operation), whether the call is async, the task's name,
severity level and dry-run flag, and the Nornir `Config` used to build a Nornir object on the
worker.

`OperationCall` holds the Operation name, the platform, the connection, the qualified name of
the task selected on the driver, and the built input.

The worker streams back, in order:

| Event | The driver relay |
|-------|------------------|
| `WirePartial` | Yields a `PartialResult` for the host |
| `WireSubtaskStarted` | Calls `subtask_instance_started` on the run's processors with a stand-in subtask |
| `WireSubtaskCompleted` | Calls `subtask_instance_completed` with the stand-in and the rebuilt results |
| `WireFinal` | Adds the subtask results to `task.results` and returns the top result with `ray` set |

`run` never raises for a task failure: the failure is in `WireFinal`. Both sides run the same
`nornir_ray` version, so there is no version negotiation.

### Worker methods

| Method | Concurrency group | Does |
|--------|-------------------|------|
| `ready()` | `control` | Returns once the event loop and the thread pool exist; the driver waits up to `worker_start_timeout` |
| `run(call)` | default | Waits for a free place, then the host's lock; runs the task; streams the events |
| `cancel(call_id)` | `control` | Cancels the call's local run, and its asyncio task for an async call |
| `abandon(call_id)` | `control` | Sync calls only; see [cancellation-and-deadlines.md](cancellation-and-deadlines.md) |
| `status()` | `control` | Returns the worker identity, node, abandoned calls still running and active calls |
| `close()` | `control` | Closes the sessions of every kept host |

## Host assignment

`assign(host_names, worker_ids)` gives each host to the worker with the highest score, where the
score is the first 8 bytes of `blake2b(f"{host}\0{worker_id}")`. A worker identity is
`"<node_id>/<slot index>"`, so a worker replaced in the same slot keeps its identity and its
hosts. Adding or removing a worker moves only the hosts that move to or from that worker.
Assignments are computed at the start of each run over the live workers. `blake2b` is used
because, unlike Python's `hash()`, it gives the same value in every process.

Placement by site is feature 002; in this version hosts go to any worker.

## Session reuse

A worker keeps one `HostSlot` per host: the `Host` object with its open sessions, an
`asyncio.Lock` (one call per host at a time, across every run of the process), and the
fingerprint of the inventory data the `Host` was built from. The fingerprint is a `blake2b` of
the cloudpickled detached host.

- Same fingerprint: the worker reuses the kept `Host` and its open sessions.
- Different fingerprint: the worker closes the old sessions (`close_connections()` or
  `aclose_connections()`) and keeps the new copy.

A host's slot is dropped, so its next call opens new sessions, when a sync call for it is
abandoned, when its worker is replaced or dies, and when the process exits. A session marked
broken is handled by Nornir on the worker, since the task runs there against the kept `Host`.

## Subtask events and subtask numbers

The worker numbers each subtask of a call when it starts (1, 2, ...). `WireSubtaskStarted`
carries the subtask's number and its parent's number (`None` for the top task);
`WireSubtaskCompleted` and `WirePartial` carry the number of the subtask that sent them; a
`NornirSubTaskError` carries the number of the subtask that failed. The driver matches each
event to the stand-in subtask of that number, so subtasks that run at the same time or share a
name reach their own stand-ins.

The stand-in subtask is a Nornir `Task` with the subtask's name, severity level, parameters
when they could be serialized, `parent_task` set to the driver task, and `host` set.

Known differences from `ThreadedRunner`:

- the stand-in's `task` attribute is not the user's function;
- subtask parameters that cannot be serialized are replaced by an empty dict;
- the hooks fire when the relay receives the events, not while the subtask runs.

## Changes to `host.data`

When the task changed `host.data` on the worker, `WireFinal.data` holds the host's new data. The
relay puts it in the driver's host, as `ThreadedRunner` leaves the task's change in the
inventory, and records the host's new fingerprint in `HostDataChanges`. The host's next call
carries the previous fingerprint in `TaskCall.replaces`, so the worker, whose kept host already
holds the change, keeps it and its sessions. A call without a matching `replaces` replaces the
kept host as usual.

## The `ray` result attribute

The top-level `Result` built from a worker's `WireFinal` gets the attribute `ray`, a frozen
dataclass `RunLocation(node_id, node_name, site, worker_id)`. `site` is `None` when the host has
none.

Results that Nornir records without a worker result have no `ray` attribute: a host cancelled
before it started, a host past its deadline, a host whose worker died, and a task that could
not be sent. Subtask results have no `ray` attribute. Nornir creates these results itself, and
adding the attribute there would need private code.

## Errors and how exceptions travel

All runner errors subclass `NornirRayError`, and each pickles with its constructor arguments
(`__reduce__`):

| Error | Raised when |
|-------|-------------|
| `TaskNotSerializableError(task_name, reason)` | The task or its parameters cannot be serialized; before any host starts |
| `RayClusterUnreachableError(address, reason)` | Roles `server` and `worker` cannot connect within `connect_timeout` |
| `WorkerDiedError(host, node, worker_id, reason)` | The host's worker died during its call |
| `RemoteTaskError(type_name, message, host)` | An exception raised on a worker cannot travel to the driver |
| `OperationTaskNotOnWorkerError(operation, platform, connection, host)` | The worker has no registration, or another task, for the Operation |
| `NoWorkerNodeError(role, address)` | No live node with a CPU can run workers |
| `RunnerSettingsError` (also a `ValueError`) | An option is unknown or invalid, or the role and address do not match |

An exception raised on a worker travels as is when it pickles and unpickles. Otherwise it
travels as a payload rebuilt on the driver without calling its constructor, which Nornir's own
exceptions need. When that also fails, it becomes a `RemoteTaskError`.

What the driver records for each outcome of a call:

| The driver observes | Host result |
|---------------------|-------------|
| `RayActorError`, `ActorDiedError` or `ActorUnavailableError` on the stream | `WorkerDiedError`; the worker's slot is marked dead and filled again at the next run |
| `WireFinal` with a failed top result | The rebuilt exception |
| The stream ends without a `WireFinal`, with no `abandon` sent | `RuntimeError` naming the host |

The runner never retries a call and never restarts a worker during a run.
