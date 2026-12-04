# nornir-ray

A [Nornir](https://github.com/nornir-automation/nornir) runner plugin that runs each host's
task on a [Ray](https://www.ray.io/) cluster instead of a local thread pool.

The runner, named `ray`, runs Nornir sync tasks, async tasks and Operations. Each node of the
cluster runs a fixed pool of worker processes. A host always goes to the same worker while the
pool does not change, so the device sessions that a task opens stay open between runs.

This project is in early development. It targets Nornir `3.7.0b1`, which adds the runner
capabilities this plugin depends on.

## Documentation

The user documentation is a Docusaurus site in `docs/`. It explains how the runner works, how
to deploy it on one machine or on a cluster, and how its internal components work. To read it
locally:

```bash
cd docs
npm ci
npm start
```

## Installation

Install the package from a checkout of this repository:

```bash
pip install .
```

The package requires Python 3.10 to 3.14, `nornir==3.7.0b1` and `ray>=2.60.1,<3`.

Workers import the task functions from the packages installed on their node. Every node that
runs workers needs the same Python packages as the machine that runs the Nornir script (the
driver): `nornir-ray`, the connection plugins and the packages that define your tasks. The
runner does not send packages to the workers. Functions defined in the script itself, or in a
notebook, are sent with the task.

When it is imported, `nornir_ray` sets `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` unless the variable is
already set. Under `uv run`, workers then use the driver's environment, and Ray does not build a
uv environment for each worker. Ray reads this variable only when `ray` is first imported: if
your script imports `ray` before `nornir_ray`, set the variable before you start the script.

## Selecting the runner

In the Nornir configuration:

```yaml
runner:
  plugin: ray
  options:
    workers_per_node: 4
```

In code:

```python
from nornir_ray import RayRunner

nr = nr.with_runner(RayRunner(workers_per_node=4))
result = nr.run(task=my_task)
```

`nr.run`, `nr.arun`, `nr.submit`, `nr.asubmit`, `nr.stream`, `nr.astream`,
`nr.run_operation` and `nr.arun_operation` work with the runner.

`runner.close()` stops the runner's workers when no other open runner in the process shares
them. When the runner started Ray, `close()` also stops that Ray once no other open runner in
the process uses it, and the runner stops it when the process exits. A Ray instance that you
started yourself keeps running.

## Runner options

| Option | Default | Meaning |
|--------|---------|---------|
| `address` | none | Address of the Ray cluster, `host:port`, for roles `server` and `worker`. Without it, role `both` uses the Ray already started in the process, or starts a local Ray |
| `role` | `both` without an address, `worker` with one | Where workers run; see "Roles" |
| `workers_per_node` | `4` | Worker processes started on each node |
| `hosts_per_worker` | `16` | Hosts that one worker runs at the same time |
| `max_abandoned_calls` | `4` | Sync calls past their deadline that a worker may still be running before the runner replaces it at the start of the next run |
| `per_host_timeout` | none | Seconds each host may run |
| `timeout` | none | Seconds the whole run may take |
| `connect_timeout` | `10` | Seconds to connect to the cluster in roles `server` and `worker` |
| `worker_start_timeout` | `60` | Seconds to wait for a new worker to start |
| `site_key` | none | Inventory data key that holds a host's site, in place of `ray.site` |

The runner reads each option from the first of these sources that sets it:

1. the arguments given to `RayRunner(...)` in code;
2. the Nornir configuration, `runner.options`, when `runner.plugin` is `ray`;
3. the environment variable `RAY_ADDRESS`, for `address` only;
4. the default.

An unknown option name or an invalid value raises `RunnerSettingsError`, which names the
option, the value and its source. When `InitNornir` builds the runner from `runner.options`,
the source of those options is the configuration.

### Deadlines

`per_host_timeout` and `timeout` work as with Nornir's built-in runners: a host past its
deadline fails with Nornir's `TaskTimeoutError`, and the other hosts continue.

- A host's deadline starts when the host starts. It keeps running while the host waits for a
  free slot on a busy worker.
- Nornir reads the deadlines before the run starts. For a runner created in code, the deadlines
  come from the arguments given to `RayRunner(...)` only: deadlines set only in the Nornir
  configuration are not read.

## Roles

| Role | Workers run on | Address |
|------|----------------|---------|
| `both` | This machine, with a local Ray. The runner starts a new local Ray when the process has none, even when the machine has joined a cluster | Must not be set |
| `server` | Every node of the cluster except the driver's node | Required |
| `worker` | Every node of the cluster, the driver's node included | Required |

Nodes that run workers are the live nodes with at least one CPU. When no node qualifies, the
run fails with `NoWorkerNodeError` before any host starts.

In roles `server` and `worker`:

- The machine that runs the Nornir script must be a node of the cluster. Join it with
  `ray start --address=<address>` first.
- When the runner cannot connect to the cluster within `connect_timeout`, the run fails with
  `RayClusterUnreachableError` before any host starts. The runner never falls back to a local
  Ray.
- When no address is set in code, in the configuration or in `RAY_ADDRESS`, the run fails with
  `RunnerSettingsError` before any host starts.

In role `both`, an address set in code, in the configuration or in `RAY_ADDRESS` makes the run
fail with `RunnerSettingsError` before any host starts, because the runner would not use it.
Remove the address, or use role `worker` or `server` to run on the cluster at that address.

## Host inventory

The inventory key `ray` holds the host's settings. Like any inventory data, it can come from a
group or from the defaults.

```yaml
hosts:
  r1:
    data:
      ray:
        site: paris
```

`site` is the only key. Unknown keys under `ray` are logged as a warning and ignored. With the
runner option `site_key: location`, the runner reads the site from `host["location"]` instead
of `ray.site`.

## Where each host ran

Each host's top-level result that a worker produced has a `ray` attribute, a `RunLocation`
with these fields:

- `node_id`: the Ray node ID;
- `node_name`: the node's name;
- `site`: the host's site, or `None`;
- `worker_id`: the worker, in the form `<node_id>/<n>`.

```python
result = nr.run(task=my_task)
location = getattr(result["r1"][0], "ray", None)
```

Results that Nornir records without a worker result have no `ray` attribute: hosts cancelled
before they started, hosts past their deadline and hosts whose worker died.

## Operations

Workers look up Operation tasks in their own registry. An Operation task reaches the workers
only when a package registers it through the `nornir.plugins.operations` or
`nornir.plugins.operation_tasks` entry points. A task registered at runtime with
`OperationRegistry.register()` exists only in the driver's process: a host whose platform
selects such a task fails with `OperationTaskNotOnWorkerError`.

## Changes a task makes to the inventory

A task runs on a worker, with a copy of the host. When the task changes `host.data`, the worker
sends the new data back with the host's result, and the runner puts it in the driver's
inventory, as `ThreadedRunner` and `AsyncioRunner` do. The host's sessions stay open. Changes
to other parts of the host, such as `hostname`, `platform`, its groups or its defaults, stay on
the worker and do not reach the driver. Data that cannot be serialized is not sent back; the
worker logs a warning.

## Cancellation

A cancelled sync task stops at its next `task.checkpoint()`, and an async task at the call it
awaits, as with `ThreadedRunner` and `AsyncioRunner`. When a sync task reaches no checkpoint
within 5 seconds, the runner stops waiting for it: the host is recorded as cancelled, and the
worker treats the call like a host past its deadline (its thread is counted as abandoned and the
host's sessions are opened again at the next run).

## Security

Each call to a worker carries the host's inventory data, including its credentials, and the
Nornir configuration. They travel inside the Ray cluster, which the runner treats as a trusted
boundary. Run the cluster on a network that only trusted machines can reach.

## Errors

Every error of the package derives from `NornirRayError` and names what failed.

| Error | Raised when | Scope |
|-------|-------------|-------|
| `RunnerSettingsError` (also a `ValueError`) | An option is unknown, invalid or missing | Creation of the runner, or the whole run before any host starts |
| `RayClusterUnreachableError` | Roles `server` and `worker` cannot connect to the cluster within `connect_timeout`, or the machine is not a node of the cluster | The whole run, before any host starts |
| `NoWorkerNodeError` | No live node can run workers for the role | The whole run, before any host starts |
| `TaskNotSerializableError` | The task function or its arguments cannot be sent to the workers | The whole run, before any host starts; one host when an Operation builds that host's input when the host starts |
| `WorkerDiedError` | The worker serving a host died during the call | That host's result |
| `RemoteTaskError` | The exception that a task raised on a worker cannot be rebuilt on the driver | That host's result |
| `OperationTaskNotOnWorkerError` | The worker has no entry-point registration for the Operation task selected for the host | That host's result |

A task that fails on one host does not change the outcome of the other hosts, and the runner
does not retry a failed host. Deadline and cancellation errors are Nornir's own
`TaskTimeoutError` and `TaskCancelledError`.

## Development

```bash
uv sync
uv run pytest
uv run ruff check && uv run ruff format --check
uv run ty check
```

See `AGENTS.md` for the repository layout and the specification workflow.

## License

Apache-2.0. See `LICENSE`.
