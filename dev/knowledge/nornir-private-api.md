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

## Gaps found so far

| Gap | Private code used | Found in |
|-----|-------------------|----------|
| Send a copy of a `Host` to another process without its connections, and re-attach it on the worker | Writes `host._async_connections`, `host._capability_connections` and `host._opening` | Prototype `wire.detach_host` and `HostActorImpl.open_connections` ([wire.py](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray/wire.py), [worker.py](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray/worker.py)) |
| Record on the driver a result produced in another process | No public method in 3.7.0a1. The prototype adds subtask results to `task.results` in `_final_result` | Prototype [runner.py](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray/runner.py) and the "Findings" section of its [design brief](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/docs/superpowers/specs/2026-11-25-ray-runner-design.md) |
| Choose the task and input of an Operation for one host before sending it to a worker | `_OperationTask` resolves its task inside `Task.start` through `_resolve` / `_resolve_call`; selecting it on the driver needs `_select` and `_set_input` | `nornir/core/operations.py` and `nornir/core/task.py` in 3.7.0b1 |

Operations also have a limit that is not a private-code issue: tasks registered at
runtime with `OperationRegistry.register()` in the driver process do not reach Ray
workers. Only tasks registered through the `nornir.plugins.operations` and
`nornir.plugins.operation_tasks` entry points do.

The prototype also uses two private Ray parameters, `ray.init(_node_ip_address=...)` and
`actor._actor_id`. Whether the new code needs them is not known yet.
