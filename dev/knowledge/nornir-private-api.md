# Private Nornir code used by the runner

The runner may use private Nornir attributes and methods where the public API in Nornir
3.7 does not cover what a distributed runner needs. Every such use lives in one adapter
module in `src/nornir_ray/` and is listed here.

## Follow-up: analysis and upstream issues (open)

Decided on 2026-11-28: keep using the private code for now. Later, do a deeper analysis
of each gap below, then open issues in
[nornir-automation/nornir](https://github.com/nornir-automation/nornir) proposing public
APIs. No issue has been opened yet. Aim to finish before Nornir 3.7.0 final, while the
runner API can still change.

## Private code used in `_nornir_adapter.py`

`tests/unit/test_private_api_boundary.py` fails when a private name used in the adapter
is missing from this list, or when another module of `src/nornir_ray/` uses private
Nornir code.

### `detach_host(host)`

Each call to a worker carries a copy of the host without its sessions (research R5 of
`dev/specs/001-runner-core`). The copy is made with `copy.copy(host)`, which shares the
inventory data, then the public `connections` dict and the three private session caches
below are replaced with empty dicts. Without this, the copy would share the driver's open
sessions, which cannot be pickled, and a session opened on the copy would also appear on
the driver's host.

| Private attribute of `Host` | What Nornir keeps in it | Why the adapter writes it |
|-----------------------------|-------------------------|---------------------------|
| `_async_connections` | Connections opened through `aopen_connection` / `aget_connection` | Empty it so the copy holds no asyncio session of the driver |
| `_capability_connections` | The capability state (plugin, declared capabilities, mode) of each connection opened through a capability-aware plugin | Empty it so `connection_mode()` and the other lookups on the copy do not see the driver's connections |
| `_opening` | One `asyncio.Future` for each connection being opened asynchronously | Empty it so the copy does not wait on a future that belongs to the driver's event loop |

`host_fingerprint(host)` uses only `detach_host` and `ray.cloudpickle`, no further
private code.

### `built_from_configuration()`

Not a private name, but it depends on how Nornir calls the runner. `InitNornir` builds the
runner in `nornir.init_nornir.load_runner` as `runner_plugin(**config.runner.options)`, and
passes no sign that the options come from the configuration. `RayRunner.__init__` calls this
function, which checks whether the caller of `__init__` is `load_runner` in module
`nornir.init_nornir` (with the public `inspect` module). When it is, the options count as the
configuration layer, so a `RunnerSettingsError` names `config` as their source. A public way
for Nornir to tell a runner where its options come from would replace it.

### `RemoteTask`

`RemoteTask` is the task that Nornir's `ThreadedRunner` runs on the driver in place of
the user's task (research R1 and R2 of `dev/specs/001-runner-core`). It subclasses Nornir's
`Task` and overrides hook methods that Nornir calls on every task.

| Private hook of `Task` | What Nornir uses it for | What `RemoteTask` does with it |
|------------------------|-------------------------|--------------------------------|
| `_resolve_call(host, asynchronous)` | Called before the host's task begins and before `task_instance_started`, to prepare `task` and `params`. An Operation selects its platform task and builds its input here | Calls the same method on the user's task (`inner._resolve_call`), then builds the host's `TaskCall` and replaces `task` with the relay that sends the call to the host's worker |
| `_aresolve_call(host)` | The same on the asynchronous path; by default it calls `_resolve_call`. An Operation awaits an asynchronous per-host `params` callable here | Awaits the same method on the user's task (`inner._aresolve_call`), then builds the host's asynchronous `TaskCall` and replaces `task` with the asynchronous relay |
| `_check_result(result)` | Checks the top-level result of the host before it is recorded; an Operation runs its output check here | Sets `inner.host` and returns the result of `inner._check_result`, so the output check of an Operation runs on the driver, on the result rebuilt from the worker |

### Operations: `_OperationTask`

`nr.run_operation` and `nr.arun_operation` hand the runner an `_OperationTask`. After
`inner._resolve_call` or `inner._aresolve_call`, it holds the task selected for the host's
platform in `task` and the built input in `params["params"]`. `RemoteTask` then sends the
worker the Operation by name instead of the task function (research R2 of
`dev/specs/001-runner-core`), so it must know that `inner` is an Operation and read which
Operation and connection it runs.

| Private name | What Nornir uses it for | Why the adapter uses it |
|--------------|-------------------------|-------------------------|
| `nornir.core.operations._OperationTask` | The task that `run_operation` and `arun_operation` build; it selects the platform task and builds the input when each host starts | `isinstance(inner, _OperationTask)` tells an Operation from a plain task, so the call carries an `OperationCall` instead of the function |
| `_OperationTask.operation` | The Operation class; its `name` is the key of the `OperationRegistry` | Gives `OperationCall.operation`, the name the worker looks up in its own registry |
| `_OperationTask.connection` | The connection name of the run; with the host's platform, it selects the task | Gives `OperationCall.connection`, and the platform through the public `host.get_connection_parameters(connection).platform` |
| `_OperationTask.per_host` | `True` when the input is a callable that builds one input for each host when the host starts | `check_sendable` serializes the shared input before any host starts only when it is `False`; when it is `True`, `RemoteTask` serializes each host's input at host start, so only that host fails (FR-020, research R11) |
| `_OperationTask.params_source` | The input given to `run_operation`: the input shared by all hosts, or the per-host callable | `check_sendable` serializes it before any host starts when the input is shared by all hosts |

The attributes `operation`, `connection`, `per_host` and `params_source` have public names but belong to a private
class, so they can change with it.

### Stand-in subtasks

A subtask runs on the worker. When the worker reports that it started, the relay creates a
stand-in subtask on the driver, so the processors receive the subtask hooks and partial
results as with `ThreadedRunner` (research R12).

| Private name | What Nornir uses it for | Why the adapter uses it |
|--------------|-------------------------|-------------------------|
| `Task._create_subtask` | Builds the subtask that `Task.run` starts: parent task, processors, severity level and the host's run state | Builds the stand-in with the same parent, processors and run state as a real subtask |
| `Task._report` | Names a partial result after the task that reported it, calls `task_instance_progress` and publishes it to the run's stream, unless the host is already recorded | Reports a subtask's partial result through the stand-in, so it reaches processors and streams with the subtask's name |
| `Task._host_state` | The run state of the host that the task runs for; `is_recorded()` tells whether the runner already recorded the host (deadline, cancellation) | Skips `subtask_instance_completed` when the host is already recorded, as `Task._finish` does |

## Gaps found so far

| Gap | Private code used | Found in |
|-----|-------------------|----------|
| Send a copy of a `Host` to another process without its connections, and re-attach it on the worker | Writes `host._async_connections`, `host._capability_connections` and `host._opening` | Prototype `wire.detach_host` and `HostActorImpl.open_connections` ([wire.py](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray/wire.py), [worker.py](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray/worker.py)) |
| Record on the driver a result produced in another process | No public method in 3.7.0a1. The prototype adds subtask results to `task.results` in `_final_result` | Prototype [runner.py](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray/runner.py) and the "Findings" section of its [design brief](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/docs/superpowers/specs/2026-11-25-ray-runner-design.md) |
| Choose the task and input of an Operation for one host before sending it to a worker | `RemoteTask` calls the `_resolve_call` / `_aresolve_call` hooks of `_OperationTask`, then reads `_OperationTask` and its `operation` and `connection` attributes to send the Operation by name | `nornir/core/operations.py` and `nornir/core/task.py` in 3.7.0b1 |

Operations also have a limit that is not a private-code issue: tasks registered at
runtime with `OperationRegistry.register()` in the driver process do not reach Ray
workers. Only tasks registered through the `nornir.plugins.operations` and
`nornir.plugins.operation_tasks` entry points do.

## Private Ray code

The prototype also uses two private Ray parameters, `ray.init(_node_ip_address=...)` and
`actor._actor_id`. The runner of `dev/specs/001-runner-core` needs neither (checked on
2026-11-29):

- `ray.init` is called with `address` only (`address="local"` in role `both`), as research
  R9 decides. When this machine is not a node of the cluster, `ray.init` fails, and
  `cluster.connect_failure_reason` reads that failure from the error message. The comparison
  of a configured address with the address of the Ray already started in the process uses
  the public `ray.util.get_node_ip_address()`.
- Workers are identified by the runner's own worker ID, `<node_id>/<n>`
  (`pool.worker_id`), not by the Ray actor ID. The node of a worker comes from the public
  `ray.get_runtime_context().get_node_id()`.

No module of `src/nornir_ray/` uses private Ray code.
