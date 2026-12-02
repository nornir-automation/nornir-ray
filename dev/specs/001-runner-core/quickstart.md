# Quickstart: validate the Ray runner core

Scenarios that show the feature works end to end. Each maps to a user story in
[spec.md](spec.md). The automated tests cover the same scenarios; this guide is for a
person checking the feature by hand, and for the reviewer of the implementation.

## Prerequisites

- Linux or macOS, Python 3.10 to 3.14, `uv`.
- From the repository root: `uv sync`.
- No Ray running for scenario 1 (`ray status` reports no cluster, or `ray stop`).

## Automated checks

```bash
uv run ruff check && uv run ruff format --check
uv run ty check
uv run pytest
```

Expected: all pass. The tests start their own local Ray and simulated devices; they need no
network device.

## Scenario 1: run an existing sync script with one configuration change (stories 1 and 6)

1. Take a Nornir script and inventory that run a sync task with the threaded runner.
2. In `config.yaml` set:

   ```yaml
   runner:
     plugin: ray
   ```

3. Run the script.

Expected:

- The results match the threaded runner's, host by host.
- `ray status` during the run shows a local Ray; after the script exits, no Ray process
  started by the script remains (`ps aux | grep raylet`).
- `result[host][0].ray` shows the node name, the site (`None` when the host has no
  `ray.site`) and a worker ID of the form `<node_id>/<n>`.

## Scenario 2: async task and Operation (story 2)

1. Run an async task with `await nr.arun(task)` and the `ray` runner.
2. Run an Operation whose platform task is registered through the
   `nornir.plugins.operation_tasks` entry point of an installed package, with
   `nr.run_operation(...)`.
3. Register a task for the same Operation only at runtime with
   `OperationRegistry.register(...)` in the script, for a platform no package registers,
   and run the Operation on a host of that platform.

Expected: steps 1 and 2 match the asyncio and threaded runners; in step 3 the host fails
with `OperationTaskNotOnWorkerError`, whose message says the task must be registered
through an entry point.

## Scenario 3: sessions kept between runs (story 3)

In one Python process (for example a notebook), run a task that opens a connection, then
run it again on the same hosts.

Expected: the device logs, or the connection plugin's counters, show one session per host,
opened during the first run only. The number of `TaskWorker` processes on the machine
(`ps aux | grep TaskWorker`) is `workers_per_node` (default 4), whatever the number of hosts.

## Scenario 4: production cluster roles (story 4)

Setup: two machines. On machine A run `ray start --head --port 6379`; on machine B (the
driver) run `ray start --address <A>:6379`. On a single machine, the automated tests cover
this scenario with `ray.cluster_utils.Cluster`.

1. Set `runner.options: {address: "<head>:6379", role: server}` and run on a machine that
   joined the cluster. Expected: every `result[host][0].ray.node_id` differs from the
   driver's node.
2. Set `role: worker`. Expected: hosts may run on the driver's node too.
3. Set `address: "127.0.0.1:1"` (nothing listens). Expected: `RayClusterUnreachableError`
   naming the address within 30 seconds; no host runs; no local Ray starts.
4. Set `role: server` without an address and without `RAY_ADDRESS`. Expected:
   `RunnerSettingsError` saying an address is required, when Nornir creates the runner.

## Scenario 5: failures, cancellation and deadlines (story 5)

Use the simulated tasks in `tests/sim/` (or equivalents):

| Action | Expected |
|--------|----------|
| A task raises `ValueError("boom")` on one host | That host's result has a `ValueError` with message `boom`; others succeed |
| Kill one `TaskWorker` process (`kill -9 <pid>`) during a long task | Its hosts fail with `WorkerDiedError` naming the host and node; others succeed; nothing is retried |
| `handle = nr.submit(task)`, then `handle.cancel()` | Sync hosts stop at their next checkpoint, async hosts at once; a second run reuses the sessions |
| `per_host_timeout=1` and a sync task blocked for 10 s on one host | That host fails with `TaskTimeoutError` after about 1 s; other hosts on the same worker are unaffected; the next run opens a new session for that host only |
| A task argument that cannot be pickled (for example a lock object) | `TaskNotSerializableError` naming the task, before any host starts |
