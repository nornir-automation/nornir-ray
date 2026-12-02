# Ray runner prototype

A first version of the Ray runner was built in the `nornir-sandbox` repository, on the
branch [`dga/feat-ray-runner-j1988`](https://github.com/opsmill/nornir-sandbox/tree/dga/feat-ray-runner-j1988).
Its design brief says the goal was "to validate the design, then move it to its own
package once it is solid". This repository is that package. It restarts from new
specifications, so treat the prototype as evidence of what works, not as the target
design.

## Sources

- Design brief: [`docs/superpowers/specs/2026-11-25-ray-runner-design.md`](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/docs/superpowers/specs/2026-11-25-ray-runner-design.md)
- Implementation plan: [`docs/superpowers/plans/2026-11-25-ray-runner.md`](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/docs/superpowers/plans/2026-11-25-ray-runner.md)
- Code: [`src/nornir_ray/`](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/src/nornir_ray), tests: [`tests/nornir_ray/`](https://github.com/opsmill/nornir-sandbox/blob/dga/feat-ray-runner-j1988/tests/nornir_ray)
- The brief cites a higher-level design, "Ray Runner for Nornir — High-Level Design",
  draft of 2026-07-21: <https://claude.ai/artifact/P3yJT3KJBXJ82ZtBgDgm2o>

## Versions the prototype used

- `nornir==3.7.0a1`. This repository targets `3.7.0b1`. What changed in the runner API
  between the two releases is not yet known.
- `ray==2.60.1`, registered as runner `ray` through the `nornir.plugins.runners`
  entry point.

## Modules

Summaries are taken from each module's docstring.

| Module | Role |
|--------|------|
| `runner.py` | `RayRunner`. Wraps each task in a proxy task and hands it to Nornir's `ThreadedRunner` (sync) or `AsyncioRunner` (async), so Nornir core records results, partial results, cancellation and deadlines. Each proxy sends the real task to the host's actor and relays the actor's events back. |
| `worker.py` | The Ray actor. One actor per host keeps the `Host` object across calls, so connections stay open for the next call (one per mode: sync and asyncio). |
| `wire.py` | Picklable data sent between the driver and the actors: `TaskCall`, a detached copy of each host, and `WirePartial` / `WireFinal` events. Needed because Nornir objects hold references to the Nornir object, processors and live connections. |
| `placement.py` | Pure function that decides which Ray node runs each host's actor: by site, weighted by node, with rendezvous hashing and a move limit per run. |
| `cluster.py` | Connecting to Ray, and the pool of per-host actors. |
| `errors.py` | Errors raised by the runner, such as `HostActorDiedError`, `RayClusterUnreachableError`, `RemoteTaskError` and `TaskNotSerializableError`. |

## Decisions recorded in the design brief

- Cancellation keeps the actor and its connection. Sync tasks stop at their next
  checkpoint, async tasks at the call they are awaiting. A sync host that passes its
  deadline has its actor killed with `ray.kill()`; the next run creates a new actor.
- No actor restarts and no task retries.
- One class implements both the sync contract (`RunnerPlugin` + `StreamingRunner`) and
  the async contract (`AsyncRunnerPlugin` + `AsyncStreamingRunner`).
- The package sets `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` on import, so that under `uv run`
  Ray workers use the driver's environment instead of each building a copy of it.

## What carried over

<!-- Extracted from dev/specs/001-runner-core on 2026-12-02 -->

Feature `001-runner-core` decided, module by module, what to keep from the prototype
(research R18 of [`dev/specs/001-runner-core`](../specs/001-runner-core/research.md)):

| Prototype module | Decision |
|------------------|----------|
| `wire.py` | Event and exception-payload design reused. `detach_host` moved to the adapter module. Call identity, Operation calls, subtask events and the host fingerprint added |
| `errors.py` | Idea reused. `HostActorDiedError` renamed `WorkerDiedError`, since a worker serves many hosts; more errors added |
| `worker.py` | Rewritten: one actor serves many hosts (ADR 0005). Its `_ProgressCollector` and the worker-local `RunContext` approach reused |
| `cluster.py` | Rewritten: a pool of workers per node instead of one actor per host |
| `runner.py` | Rewritten on the same proxy approach (ADR 0003) |
| `placement.py` | Not carried over. Site placement and balancing are features 002 and later; rendezvous hashing is reimplemented in `assignment.py` |

For the decisions listed in the design brief:

- Cancellation keeps the worker and its sessions: carried over.
- A sync host past its deadline no longer kills its actor. Its call is abandoned, and a worker
  with too many abandoned calls is replaced between runs (see
  [cancellation-and-deadlines.md](cancellation-and-deadlines.md)).
- No restarts and no retries: carried over.
- One class implements the sync and async runner contracts: carried over.
- `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` is set when the package is imported: carried over (ADR 0002).
