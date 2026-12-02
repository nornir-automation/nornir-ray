---
status: accepted
date: 2026-11-29
decision-makers: Damien Garros
---

# The runner never sends code: workers need the driver's packages

## Context and problem statement

ADR 0001 decided that workers have the same packages installed as the driver and that tasks
are sent by reference (spec FR-025). Ray can also send code to workers through a
`runtime_env`. A script or a notebook defines its task functions in `__main__`, which workers
cannot import. The runner must decide how task functions reach the workers, and what happens to
functions defined in `__main__`.

The decision was taken while planning `001-runner-core` (research R11 of
`dev/specs/001-runner-core/research.md`, marked "Confirm" there) and accepted when the spec was
extracted.

## Decision drivers

- Spec FR-025: tasks reach workers by reference; workers have the driver's packages.
- Spec FR-020: a task that cannot be sent fails before any host starts.
- Scripts and notebooks that define their tasks in `__main__` must keep working.

## Considered options

- Serialize the task function and its parameters with `ray.cloudpickle`. Functions importable
  from a module travel by reference; functions defined in `__main__` travel by value, as Ray
  does for its own remote functions. The runner never ships packages and never sets a
  `runtime_env`.
- Accept only functions importable from a module, and refuse functions defined in `__main__`.
- Ship the driver's code to the workers through a Ray `runtime_env`.

## Decision outcome

Chosen option: serialize with `ray.cloudpickle` and never ship packages, because FR-025 is read
as "the runner does not ship code", and refusing functions defined in `__main__` would break
scripts and notebooks.

Before any host starts, the driver serializes the task function and its parameters (for an
Operation with one input for all hosts, that input). A failure raises
`TaskNotSerializableError` naming the task and the reason, and no host starts. An Operation's
per-host input is built when the host starts; when it cannot be serialized, only that host fails
with the same error.

### Consequences

- Good, because the user installs the same packages on every node and the runner does not
  manage environments.
- Good, because scripts and notebooks run unchanged.
- Bad, because a function from a package that a worker lacks fails on that worker, not on the
  driver.
- Bad, because the functions a `__main__` function calls must also be serializable or
  importable on the workers.

### Confirmation

`tests/integration/test_unsendable.py` checks the failure before any host starts, a function
defined in `__main__`, and an Operation input that cannot be serialized.

## More information

- How exceptions raised on a worker reach the driver: `dev/knowledge/runner-architecture.md`.
- Related: ADR 0004 (Operations reach workers by name, not as functions).
