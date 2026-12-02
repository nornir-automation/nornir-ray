---
status: accepted
date: 2026-11-29
decision-makers: Damien Garros
---

# One async Ray actor per worker slot serves many hosts

## Context and problem statement

ADR 0001 decided that each node runs a pool of actors (default 4) and that each actor serves
many hosts, sync tasks in a thread pool and async tasks in an event loop. The target scale is
thousands of hosts. The prototype used one actor per host. This record fixes the kind of Ray
actor and how it runs sync and async tasks side by side.

The decision was taken while planning `001-runner-core` (research R3 of
`dev/specs/001-runner-core/research.md`) and accepted when the spec was extracted.

## Decision drivers

- Spec FR-012 and SC-004: the number of worker processes does not depend on the number of
  hosts.
- One process must hold hundreds of sessions and calls, sync and async.
- Control calls (`cancel`, `abandon`, `status`) must reach a worker while it runs tasks.

## Considered options

- An asynchronous Ray actor (`TaskWorker`, `async def` methods on one event loop). Sync tasks
  run in a `ThreadPoolExecutor`, async tasks on the event loop. A second concurrency group,
  `control`, serves the control calls.
- A sync actor with `max_concurrency` threads.
- One actor per host, as in the prototype.

## Decision outcome

Chosen option: one asynchronous Ray actor per worker slot, because its event loop runs async
tasks directly and still hands sync tasks to a thread pool, so one process serves both kinds of
host.

Each worker:

- admits at most `hosts_per_worker` calls at once, sync and async together; further calls wait
  in arrival order;
- has `hosts_per_worker + max_abandoned_calls` threads for sync tasks, so abandoned calls do not
  reduce its capacity until it is replaced;
- runs each call through a worker-local Nornir `RunContext` without deadlines, so
  `task.checkpoint()`, partial results and cancellation behave as on the driver;
- is created with `num_cpus=0`, `max_restarts=0`, `max_task_retries=0`, and a hard node
  affinity;
- is not detached: Ray stops it when the driver process exits.

### Consequences

- Good, because thousands of hosts need tens of worker processes, not thousands.
- Good, because control calls run in the `control` concurrency group and are never queued
  behind runs.
- Bad, because the `control` group runs in another thread than the event loop, so state that
  both use needs a lock (the worker's host slots use `threading.Lock`).
- Bad, because a sync task blocked past its deadline keeps one thread busy until it returns
  (ADR 0001); the spare threads and worker replacement limit the effect.

A sync actor was rejected because it has no event loop for async tasks. One actor per host was
rejected in ADR 0001 because it needs thousands of processes at the target scale.

### Confirmation

`tests/integration/test_worker.py` and `test_scale.py` check the worker's limits and that the
number of workers does not grow with the number of hosts.

## More information

- The driver-to-worker protocol: `dev/knowledge/runner-architecture.md`.
- Cancellation, deadlines and worker replacement: `dev/knowledge/cancellation-and-deadlines.md`.
