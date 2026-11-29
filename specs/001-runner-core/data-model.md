# Data model: Ray runner core

Entities of the runner, their fields, rules and state changes. Field types are Python
types. Requirement numbers refer to [spec.md](spec.md); decision numbers (R1 to R18) refer
to [research.md](research.md).

## RunnerSettings

Settings for the whole run, after the sources are merged (FR-005, FR-007, R10). Frozen
dataclass in `src/nornir_ray/settings.py`.

| Field | Type | Default | Rules |
|-------|------|---------|-------|
| `address` | `str \| None` | `None` | Code, then configuration, then `RAY_ADDRESS`. `"host:port"` |
| `role` | `Literal["both", "server", "worker"]` | `both` without an address, `worker` with one | `server` and `worker` need an address, else `RunnerSettingsError` |
| `workers_per_node` | `int` | 4 | ≥ 1 |
| `hosts_per_worker` | `int` | 16 | ≥ 1; sync thread pool size and limit of async hosts at once, per worker |
| `max_abandoned_calls` | `int` | 4 | ≥ 0; a worker with more abandoned calls still running is replaced before the next run |
| `per_host_timeout` | `float \| None` | `None` | Positive finite seconds; passed to Nornir's `RunOptions` |
| `timeout` | `float \| None` | `None` | Positive finite seconds; passed to Nornir's `RunOptions` |
| `connect_timeout` | `float` | 10.0 | Positive seconds; roles `server` and `worker` only |
| `worker_start_timeout` | `float` | 60.0 | Positive seconds |
| `site_key` | `str \| None` | `None` | `None` reads `ray.site`; otherwise the data key that holds the site |
| `sources` | `dict[str, Literal["code", "config", "env", "default"]]` | | Where each field's value came from; used in error messages and tests |

Validation errors raise `RunnerSettingsError` naming the field, the value and its source.
Unknown option names raise `RunnerSettingsError` at creation (code layer) or at the first
run (configuration layer).

## HostSettings

Settings for one host (FR-006, R10). Built on the driver from `host.get("ray")`, so Nornir's
inheritance through groups and defaults applies.

| Field | Type | Rules |
|-------|------|-------|
| `site` | `str \| None` | From `ray.site`, or from `host.get(site_key)` when `site_key` is set. Recorded on results; does not affect placement in this feature |

Unknown keys under `ray` are logged at warning level and ignored.

## WorkerId and TaskWorker

A long-lived Ray actor on one node that serves many hosts (FR-012, R3).

| Field | Type | Rules |
|-------|------|-------|
| `worker_id` | `str` | `"<node_id>/<slot index>"`, slot index in `0 .. workers_per_node - 1`. Stable across replacement in the same slot |
| `node_id` | `str` | Ray node ID |
| `node_name` | `str` | Ray node name, or the node ID when it has none |
| `hosts` | `dict[str, HostSlot]` | Kept on the worker |
| `abandoned_running` | `int` | Abandoned sync calls whose thread has not returned |
| `calls` | `dict[str, ActiveCall]` | Calls in progress, by `call_id` |

States, as seen by the driver's pool:

```text
starting --ready()--> ready --abandoned_running > max_abandoned_calls, no call in flight--> retiring --kill--> (slot empty)
starting --timeout or error--> (slot empty, this run uses the other workers)
ready --RayActorError on a call--> dead --next run--> (slot empty)
(slot empty) --next run, node alive--> starting
(node leaves) --> slots of that node removed
```

A slot is filled again only at the start of a run; nothing is retried or restarted during a
run (FR-016).

## HostSlot

Kept by a worker for each host it has served.

| Field | Type | Rules |
|-------|------|-------|
| `host` | `nornir.core.inventory.Host` | Holds the host's open sessions |
| `fingerprint` | `str` | Fingerprint of the inventory data the `host` was built from. A call with another fingerprint closes the sessions and replaces `host` (R5) |
| `lock` | `asyncio.Lock` | One call per host at a time, also across concurrent runs |

Removed when a sync call of the host is abandoned, when the worker is replaced or dies, or
when the process exits.

## HostAssignment

Mapping from host name to `worker_id` (FR-013, R4). Computed at the start of each run by
`assign(host_names, worker_ids)`. Rule: for each host, the worker with the highest
`blake2b(host + "\0" + worker_id)` score. Adding or removing a worker moves only the hosts
that move to or from that worker.

## TaskCall and OperationCall

What the driver sends to a worker for one host (`src/nornir_ray/wire.py`).

`TaskCall`:

| Field | Type | Rules |
|-------|------|-------|
| `call_id` | `str` | `uuid4` hex; unique per host and run |
| `host` | `Host` | Detached copy, without sessions (R5) |
| `fingerprint` | `str` | Of the detached host |
| `site` | `str \| None` | From `HostSettings` |
| `fn` | `Callable \| None` | The task function; `None` for an Operation |
| `params` | `dict[str, Any]` | Serializable; checked before any host starts (FR-020) |
| `operation` | `OperationCall \| None` | Set for an Operation |
| `asynchronous` | `bool` | Sync or async path |
| `name`, `severity_level`, `global_dry_run` | | As on the Nornir `Task` |
| `config` | `nornir.core.configuration.Config` | Used to build the worker-side `Nornir` object |

`OperationCall`: `operation: str`, `platform: str`, `connection: str`,
`task_qualname: str` (task selected on the driver), `input: Any` (built on the driver).

## Wire events

What a worker streams back for one call, in order.

| Event | Fields | Driver action |
|-------|--------|---------------|
| `WirePartial` | `result`, `progress` | Yield a `PartialResult` for the host |
| `WireSubtaskStarted` | `name`, `severity_level`, `params` | `processors.subtask_instance_started(stand-in, host)` (R12) |
| `WireSubtaskCompleted` | `name`, `results: list[WireResult]` | `processors.subtask_instance_completed(stand-in, host, results)` |
| `WireFinal` | `results: list[WireResult]`, `location: RunLocation` | Add subtask results to `task.results`, return the top result with `ray` set |

`WireResult`: `name`, `result`, `changed`, `diff`, `failed`, `exception` (portable form, R11),
`severity_level`.

## RunLocation

The `ray` attribute of each host's final result (FR-023, R13). Frozen dataclass, exported
from `nornir_ray`.

| Field | Type |
|-------|------|
| `node_id` | `str` |
| `node_name` | `str` |
| `site` | `str \| None` |
| `worker_id` | `str` |

## Call lifecycle on the driver (one host)

```text
pending --driver slot free--> started --send TaskCall--> waiting
waiting --WirePartial / subtask events--> waiting
waiting --WireFinal--> recorded (result with `ray`)
waiting --cancel--> cancel sent --WireFinal with TaskCancelledError--> recorded
waiting --sync deadline--> recorded by Nornir --abandon sent--> (worker discards later output)
waiting --async deadline--> handled as cancel
waiting --RayActorError--> recorded (WorkerDiedError naming host, node, worker)
```
