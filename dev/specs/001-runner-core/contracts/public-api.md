# Contract: public API of `nornir_ray`

What users and Nornir rely on. Anything not listed here is internal and may change.

## Package exports

`from nornir_ray import ...`:

- `RayRunner`
- `RunLocation`
- `NornirRayError`, `TaskNotSerializableError`, `RayClusterUnreachableError`,
  `WorkerDiedError`, `RemoteTaskError`, `OperationTaskNotOnWorkerError`,
  `NoWorkerNodeError`, `RunnerSettingsError`
- `__version__`

## Entry point

`pyproject.toml`:

```toml
[project.entry-points."nornir.plugins.runners"]
ray = "nornir_ray:RayRunner"
```

Selecting it: `runner: {plugin: ray, options: {...}}` in the Nornir configuration, or
`nr.with_runner(RayRunner(...))` in code (FR-004).

## `RayRunner`

```python
class RayRunner:
    cancellation_depth: CancellationDepth  # "checkpoint"
    supports_background: bool              # True
    run_options: RunOptions                # per_host_timeout, timeout

    def __init__(
        self,
        address: str | None = None,
        role: Literal["both", "server", "worker"] | None = None,
        workers_per_node: int | None = None,
        hosts_per_worker: int | None = None,
        max_abandoned_calls: int | None = None,
        per_host_timeout: float | None = None,
        timeout: float | None = None,
        connect_timeout: float | None = None,
        worker_start_timeout: float | None = None,
        site_key: str | None = None,
    ) -> None: ...

    def run(self, task: Task, hosts: list[Host]) -> AggregatedResult: ...
    def execute(self, task: Task, hosts: list[Host], run: RunContext) -> Iterator[None]: ...
    async def arun(self, task: Task, hosts: list[Host]) -> AggregatedResult: ...
    async def aexecute(self, task: Task, hosts: list[Host], run: RunContext) -> None: ...
    def close(self) -> None: ...
```

It implements Nornir's `RunnerPlugin`, `StreamingRunner`, `AsyncRunnerPlugin` and
`AsyncStreamingRunner` protocols (`nornir/core/plugins/runners.py`), so `Nornir.run`,
`arun`, `submit`, `asubmit`, `stream`, `astream`, `run_operation` and `arun_operation`
work with it.

`cancellation_depth` is `"checkpoint"`: it is one value for both paths, and the sync path
delivers at checkpoints. The async path interrupts at the awaited call, like
`AsyncioRunner`.

Behaviour:

| Call | Guarantee |
|------|-----------|
| `RayRunner(...)` | Validates the options given; raises `RunnerSettingsError` for an unknown or invalid value, with source `config` when `InitNornir` builds the runner from `runner.options` and `code` otherwise. Does not connect to Ray |
| First `run`/`arun`/`execute`/`aexecute` | Merges the configuration (R10), checks that roles `server`/`worker` have an address and that role `both` has none, connects to Ray (R9), starts the workers. Fails before any host starts with `RunnerSettingsError`, `RayClusterUnreachableError`, `NoWorkerNodeError` or `TaskNotSerializableError` |
| Each run | Every host is recorded exactly once; one host's failure does not change another's outcome (FR-015); no retry (FR-016) |
| Zero hosts | Returns an empty result; starts no workers |
| `close()` | Kills the workers of this runner's pool if no other open runner shares it, and stops Ray if the runner started it and no other open runner uses it. Idempotent |

Options set in the Nornir configuration use the same names, for example:

```yaml
runner:
  plugin: ray
  options:
    address: "10.0.0.1:6379"
    role: server
    workers_per_node: 4
```

## Host inventory key `ray`

```yaml
hosts:
  r1:
    data:
      ray:
        site: paris
```

`site` may come from a group or the defaults. With the runner option `site_key: location`,
the site is read from `host["location"]` instead.

## `RunLocation`

```python
@dataclass(frozen=True)
class RunLocation:
    node_id: str
    node_name: str
    site: str | None
    worker_id: str
```

Set as `result.ray` on each host's top-level final result produced by a worker
(`nr.run(...)[host][0].ray`). Not set on results Nornir records without a worker result
(cancelled before start, deadline, worker died); read it with `getattr(result, "ray", None)`.

## Errors

All derive from `NornirRayError`. Each message names what failed.

| Error | Raised when | Attributes | Scope |
|-------|-------------|------------|-------|
| `TaskNotSerializableError` | Task function or arguments cannot be sent (FR-020) | `task_name`, `reason` | Whole run, before any host; or one host for a per-host Operation input |
| `RayClusterUnreachableError` | Roles `server`/`worker` cannot connect within `connect_timeout` (FR-010) | `address`, `reason` | Whole run, before any host |
| `WorkerDiedError` | The worker serving a host died during its call (FR-017) | `host`, `node`, `worker_id`, `reason` | That host's result |
| `RemoteTaskError` | A task's exception cannot be rebuilt on the driver (FR-021) | `type_name`, `message`, `host` | That host's result |
| `OperationTaskNotOnWorkerError` | The worker has no entry-point registration for the Operation task selected on the driver (story 2.3) | `operation`, `platform`, `connection`, `host` | That host's result |
| `NoWorkerNodeError` | No live node can run workers for the role | `role`, `address` | Whole run, before any host |
| `RunnerSettingsError` (also a `ValueError`) | Invalid, unknown or missing setting | `field`, `value`, `source` | Creation, or whole run before any host |

Deadline and cancellation errors are Nornir's own `TaskTimeoutError` and
`TaskCancelledError`, as with the built-in runners.

## Documentation obligations

The README states:

- workers need the same Python packages installed as the driver (FR-025);
- the Ray cluster is a trusted boundary and host credentials travel inside it
  (constitution, technology constraints);
- Operation tasks must be registered through entry points to reach workers.
