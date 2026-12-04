---
status: accepted
date: 2026-11-29
decision-makers: Damien Garros
---

# One Ray connection and shared worker pools per process

## Context and problem statement

ADR 0001 decided that actors live as long as the driver process and that each host keeps its
connection open between runs. A script can initialize Nornir more than once, and
`Nornir.with_runner` creates a new `RayRunner` each time. If each runner had its own
connection and its own workers, a new runner would open every host's sessions again.

The decision was taken while planning `001-runner-core` (research R15 of
`dev/specs/001-runner-core/research.md`) and accepted when the spec was extracted.

## Decision drivers

- Spec FR-014: a host's sessions are reused between runs in the same process.
- A new `Nornir` object or a new runner in the same process should not reopen sessions.
- Two runs that reach the same host at the same time must never use its sessions at once.

## Considered options

- Keep the Ray connection and the worker pools in a module-level registry (`cluster.py`).
  Runners with the same pool settings (`workers_per_node`, `hosts_per_worker`,
  `max_abandoned_calls`) share one pool.
- Give each `RayRunner` its own connection and its own pool.

## Decision outcome

Chosen option: a process-wide registry, because host sessions then survive a new runner or a new
`Nornir` object in the same process.

- Every `RayRunner` of the process shares one Ray connection. Ray that the runners started stops
  when the last open runner closes, or at process exit. Ray that was running before the first
  run is never stopped.
- Runners with the same pool settings share one worker pool. The pool closes its workers'
  sessions and kills its workers when its last runner closes.
- Two runs that reach the same host wait on the host's lock on the worker.

### Consequences

- Good, because `with_runner` and a second `InitNornir` reuse the open sessions.
- Good, because concurrent runs never use one host's sessions at the same time.
- Bad, because the runner holds process-wide state, which tests must account for (each test
  closes its runners; tests of Ray start and stop run in a separate process).
- Bad, because runners with different pool settings open their own sessions for the same host.

The per-runner option was rejected because each new runner would open every host's sessions
again.

### Confirmation

`tests/integration/test_sessions.py` checks that a new runner with the same pool settings, and
`with_runner`, reuse the sessions, and that a runner with other pool settings opens its own.
`tests/integration/test_concurrent_runs.py` checks that no session is used by two calls at once.
`tests/integration/test_lifecycle.py` checks when Ray stops.

## More information

- Reuse of workers across driver processes is a later feature (ADR 0001).
- Who owns Ray and when it stops: `dev/knowledge/settings-and-roles.md`.
