# Contract: driver to worker protocol

Internal contract between the driver and the `TaskWorker` Ray actor
(`src/nornir_ray/worker.py`). Both sides run the same `nornir_ray` version (workers have the
same packages as the driver, FR-025), so there is no version negotiation. Types are in
[../data-model.md](../data-model.md).

## Actor creation

```python
TaskWorker.options(
    num_cpus=0,
    max_restarts=0,
    max_task_retries=0,
    concurrency_groups={"control": 16},
    scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False),
).remote(worker_id: str, hosts_per_worker: int, max_abandoned_calls: int)
```

## Methods

| Method | Group | Returns | Behaviour |
|--------|-------|---------|-----------|
| `ready()` | control | `WorkerStatus` | Returns once the event loop and thread pool exist. The driver waits up to `worker_start_timeout` |
| `run(call: TaskCall)` | default | Ray streaming generator of wire events | Waits for a free place (`hosts_per_worker`), then the host's lock; gets or builds the `HostSlot`; runs the task through a local `RunContext`; streams `WirePartial`, `WireSubtaskStarted`, `WireSubtaskCompleted`, then exactly one `WireFinal`. Never raises for a task failure: failures are in `WireFinal`. When the task's results cannot be turned into a `WireFinal`, the `WireFinal` holds the error that prevented it as the host's failure; when even that fails, the stream ends without a `WireFinal`. An Operation whose task is not in the worker's `OperationRegistry`, or is a different task, ends with a `WireFinal` holding `OperationTaskNotOnWorkerError` |
| `cancel(call_id)` | control | `None` | Cancels the call's local run; for an async call also cancels its asyncio task. Unknown or finished `call_id`: no effect |
| `abandon(call_id)` | control | `None` | Sync calls only. Cancels the local run, marks the call abandoned (its later output is discarded and `run` ends without a `WireFinal`), drops the host's slot, adds one to `abandoned_running` until the thread returns, then closes that old `Host`'s sessions |
| `status()` | control | `WorkerStatus(worker_id, node_id, node_name, abandoned_running, active_calls)` | Read at the start of each run |
| `close()` | control | `None` | Closes every kept host's sessions; used by `RayRunner.close()` before the actor is killed |

## Subtask numbers

The worker numbers each subtask of a call when it starts (1, 2, ...). `WireSubtaskStarted`
carries the subtask's number and its parent's number (`None` for the top task),
`WireSubtaskCompleted` and `WirePartial` carry the number of the subtask that sent them (`None`
for the top task), and a `NornirSubTaskError` carries the number of the subtask that failed. The
driver matches each event to the stand-in of that number, so subtasks that run at the same time
or share a name reach their own stand-ins.

## Changes to `host.data`

When the task changed `host.data`, `WireFinal.data` holds the host's new data. The driver puts
it in its own host and records the host's new fingerprint. The host's next call carries the
previous call's fingerprint in `TaskCall.replaces`: the worker, whose kept host already holds
the change, keeps it and its sessions. A call without a matching `replaces` replaces the kept
host as usual.

## Guarantees

- One call per host at a time on a worker, across all runs of the process.
- A host's sessions are reused when the call's fingerprint matches the kept slot.
- The worker never retries a call and never calls the task twice for one `call_id`.
- Events of one call arrive in the order they were produced.
- The worker applies no deadlines; the driver does.

## Driver-side failure mapping

| Driver observes | Host result |
|-----------------|-------------|
| `ray.exceptions.RayActorError` (or `ActorDiedError`, `ActorUnavailableError`) on the stream | `WorkerDiedError(host, node, worker_id, reason)`; the slot is marked dead |
| `WireFinal` with a failed top result | The rebuilt exception (R11) |
| No `WireFinal` after `abandon` | Already recorded by Nornir with `TaskTimeoutError` |
| No `WireFinal` within `CANCEL_GRACE` (5 s) after `cancel` | Recorded as cancelled; the sync call is then abandoned |
| Stream ends without a `WireFinal`, without `abandon` | `RuntimeError` naming the host |
