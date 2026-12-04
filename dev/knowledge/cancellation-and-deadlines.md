# Cancellation, deadlines and abandoned calls

## Overview

What the Ray runner does when a run is cancelled, when a host passes its deadline, and when the
driver process is interrupted, on the sync and async paths; and when a worker is replaced
because it holds too many abandoned calls. The calls and events named here are described in
[runner-architecture.md](runner-architecture.md).

<!-- Extracted from dev/specs/001-runner-core on 2026-12-02 -->

Sources: research R6 to R8 of [`dev/specs/001-runner-core`](../specs/001-runner-core/research.md),
`contracts/worker-protocol.md`, the docstrings of `src/nornir_ray/relay.py` and
`src/nornir_ray/pool.py`, and the fixes made after the review of `001-runner-core`.

## Rules that hold in every case

- Nornir core applies the deadlines (`per_host_timeout`, `timeout`) on the driver, as with the
  built-in runners. The deadline error is Nornir's `TaskTimeoutError`.
- Workers apply no deadlines. Each call runs through a worker-local `RunContext` without them.
- Cancellation keeps the workers and the hosts' sessions.
- The runner never retries a call and never restarts a worker during a run.

## Constants

| Name | Value | Where | Meaning |
|------|-------|-------|---------|
| `POLL_INTERVAL` | 0.2 s | `relay.py` | How often a sync relay stops waiting on the worker to call `task.checkpoint()` |
| `CANCEL_GRACE` | 5 s | `relay.py` | How long a cancelled relay waits for the worker's final result |

Neither is a runner option.

## Cancellation

The relays register `dispatcher.cancel` with `run.add_cancel_callback`. On cancellation, the
driver sends `cancel(call_id)` to the worker of every call of the run that is still running. The
worker calls `cancel()` on the call's local `RunContext`; for an async call it also cancels the
asyncio task.

Sync path:

1. A sync task on the worker stops at its next `task.checkpoint()`.
2. On the driver, `TaskCancelledError` reaches the relay, from `task.checkpoint()` in its wait
   loop or thrown in at a `yield`. The relay stops yielding partial results, sends `cancel`, and
   waits up to `CANCEL_GRACE` for the worker's final result. That result holds the interruption
   and the subtask results completed before it, as `ThreadedRunner` records them.
3. When no final result arrives within `CANCEL_GRACE`, the relay sends `abandon(call_id)`: the
   host is recorded as cancelled, and the worker treats the call as after a deadline (below).

Async path:

1. An async task on the worker stops at the call it awaits.
2. On the driver, `asyncio.CancelledError` (or a `TaskInterruptedError`) reaches the relay. The
   relay sends `cancel`, waits up to `CANCEL_GRACE` (shielded) for the worker's final result to
   copy the completed subtask results into `task.results`, then raises the cancellation again
   so Nornir records the host as `AsyncioRunner` does.

## Deadlines

Sync path: when the host passes its deadline, `task.checkpoint()` in the relay's wait loop
raises `TaskTimeoutError`. The relay sends `abandon(call_id)` and returns at once, since Nornir
already recorded the host. The worker then:

- cancels the call's local run, in case the task reaches a checkpoint;
- marks the call abandoned and discards anything it produces later; `run` ends without a
  `WireFinal`;
- drops the host's slot, so the host's next call opens new sessions;
- adds one to its count of abandoned calls still running, until the call's thread returns;
- when the thread returns, closes the sessions of the old `Host`.

Async path: the deadline cancels the relay, which is handled as a cancellation. The session is
kept, since the async task stopped at the call it awaited.

A host's deadline starts when the driver starts the host, as with `ThreadedRunner`. It keeps
running while the host waits for a free place on a busy worker.

## Interruption on the driver (Ctrl-C, process exit)

When `execute` is interrupted outside the hosts (for example `KeyboardInterrupt`), it calls
`dispatcher.stop()`. Each sync relay that is still waiting then raises `RunInterruptedError`,
sends `cancel(call_id)` to its worker, and raises at once, so the task stops at its next
checkpoint on the worker. `dispatcher.finish()` always releases the run's placement.

This path was added after the review of `001-runner-core`. Before the fix, an interrupted sync
run left its calls running on the workers.
`tests/integration/test_lifecycle.py::test_interrupt_during_a_sync_run_cancels_the_calls_on_the_workers`
checks that the workers report no active call after the interruption.

## Spare threads and worker replacement

A worker has `hosts_per_worker + max_abandoned_calls` threads for sync tasks, and admits at most
`hosts_per_worker` calls at once. Up to `max_abandoned_calls` abandoned calls therefore do not
reduce its capacity.

At the start of each run, the pool reads `status()` of each idle worker. A worker whose
abandoned calls still running are more than `max_abandoned_calls` (default 4) is retired: killed,
and its slot filled again. A worker that a run in progress in this process uses is retired at a
later run. A worker that does not answer `status()` in time is kept.

The rule replaces the prototype's, which killed the actor at the first deadline. That rule broke
the sessions of every other host on the worker (spec story 5, scenario 4).

## Driver-side outcomes

| The driver observes | Host result |
|---------------------|-------------|
| No `WireFinal` after `abandon` | Already recorded by Nornir with `TaskTimeoutError` |
| No `WireFinal` within `CANCEL_GRACE` after `cancel` | Recorded as cancelled; the sync call is then abandoned |
| `WireFinal` holding `TaskCancelledError` | Recorded as cancelled, with the subtask results completed before it |
