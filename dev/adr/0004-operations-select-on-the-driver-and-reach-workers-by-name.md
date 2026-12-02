---
status: accepted
date: 2026-11-29
decision-makers: Damien Garros
---

# Operations select their task on the driver and reach workers by name

## Context and problem statement

Nornir 3.7 Operations choose a task for each host from the host's platform, build the host's
input, and check the task's output. A per-host `params` callable can also build the input. The
runner must decide which of these steps run on the driver and which run on the worker, and how
the selected task reaches the worker.

The decision was taken while planning `001-runner-core` (research R2 of
`dev/specs/001-runner-core/research.md`) and accepted when the spec was extracted.

## Decision drivers

- Principle I: selection errors (`OperationNotRegisteredError`, `SyncTaskOnAsyncRunError`,
  `AsyncTaskOnSyncRunError`, `OperationInputError`) are raised and recorded as with the
  built-in runners.
- Spec story 2, scenario 3: a task registered only at runtime, and so unknown to the workers,
  fails with a clear error.
- The user's per-host `params` callable should not need to be serializable.

## Considered options

- Select the task, build the input and check the output on the driver. Send the worker the
  Operation name, the platform, the connection, the qualified name of the selected task and
  the built input. The worker looks the task up in its own `OperationRegistry`.
- Run the whole Operation on the worker.
- Select on the driver, and send the selected task function to the worker.

## Decision outcome

Chosen option: select on the driver and send the Operation by name, because Nornir's own
selection and output-check code then runs unchanged on the driver, and a task the worker does
not have fails with a clear error instead of being shipped.

### Consequences

- Good, because selection errors and output-check errors are raised and recorded as with the
  built-in runners.
- Good, because the per-host `params` callable stays on the driver and need not be
  serializable.
- Good, because a worker without the registration, or with a different task, fails the host
  with `OperationTaskNotOnWorkerError`. Its message says that the task must be registered
  through the `nornir.plugins.operations` and `nornir.plugins.operation_tasks` entry points.
- Bad, because Operations registered only at runtime on the driver cannot run on the Ray
  runner.

Running the whole Operation on the worker was rejected because the `params` callable would
need to be serializable and the output-check error would be built on the worker. Shipping the
selected function was rejected because it hides the runtime-registration limit that the spec
asks to report.

### Confirmation

`tests/integration/test_operations.py` checks selection errors, output checks, and the error
for a task that the worker does not have.

## More information

- The private hook methods used by the stand-in task: `dev/knowledge/nornir-private-api.md`.
- Related: ADR 0003 (stand-in task) and ADR 0006 (the runner never sends code).
