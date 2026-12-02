---
status: accepted
date: 2026-11-29
decision-makers: Damien Garros
---

# Run hosts through Nornir's `ThreadedRunner` and `AsyncioRunner`, with a stand-in task on the driver

## Context and problem statement

Principle I of the constitution requires that a task run on the Ray runner gives the same
results, partial results and events as with `ThreadedRunner` and `AsyncioRunner`. Nornir core
records each host, fires the top-level processor events, applies cancellation and deadlines,
and feeds streams. The runner must either reuse that code or write its own.

The decision was taken while planning `001-runner-core` (research R1 of
`dev/specs/001-runner-core/research.md`) and accepted when the spec was extracted.

## Decision drivers

- Principle I: same results, partial results and events as the built-in runners.
- Principle II: use the public Nornir API; private Nornir code stays in one adapter module.
- The prototype used the same approach and it worked (`dev/knowledge/prototype.md`).

## Considered options

- Hand a stand-in task (`RemoteTask`) to Nornir's public `ThreadedRunner.execute` and
  `AsyncioRunner.aexecute`. The stand-in task sends the real task to the host's worker and
  relays the worker's events back.
- Write a coordinator on `RunContext.start_host` and `astart_host`, so a host starts only when
  its worker has a free place.
- Record results directly into `RunContext`.

## Decision outcome

Chosen option: hand a stand-in task to Nornir's own runners, because Nornir core then records
every host exactly as with the built-in runners, and both runner classes are public.

### Consequences

- Good, because a whole class of differences from the built-in runners cannot occur: Nornir
  core records the hosts, fires the events and applies cancellation and deadlines.
- Good, because the runner uses public Nornir classes for the run itself.
- Bad, because the driver runs at most `total_slots = live workers × hosts_per_worker` hosts at
  once, and a host's deadline starts when the driver starts it. When rendezvous hashing gives
  one worker more hosts than the others, a host can wait at that worker while its deadline runs.
  Balanced placement is a later feature (ADR 0001).
- Bad, because the stand-in task is a subclass of Nornir's `Task` that overrides private hook
  methods (`_resolve_call`, `_aresolve_call`, `_check_result`); these are listed in
  `dev/knowledge/nornir-private-api.md`.

The coordinator option was rejected because it duplicates the cancel and drain logic of
`_ThreadedRun` and `_AsyncioRun`, which are private and cannot be imported. Recording results
directly was rejected because it needs private `_HostState` methods.

### Confirmation

The parity tests (`tests/integration/test_sync_parity.py`, `test_async_parity.py`) run the
same simulated tasks through the built-in runners and `RayRunner`, and compare results, partial
results, failure states, stream events and processor events host by host.

## More information

- How a run works from end to end: `dev/knowledge/runner-architecture.md`.
- Revisit if Nornir offers a public way to start a host only when a slot is free, or when
  balanced placement needs the driver to control when each host starts.
