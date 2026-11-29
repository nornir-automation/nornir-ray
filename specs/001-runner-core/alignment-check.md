# Alignment check: 001-runner-core

## Source

- The inline request passed to the `opsmill-prep` workflow (feature description for `001-runner-core`).
- [`dev/adr/0001-first-release-scope-and-runner-design.md`](../../dev/adr/0001-first-release-scope-and-runner-design.md), which the request names as its source of decisions.
- Compared against [`spec.md`](spec.md). Deliberate changes made after the request are recorded in [`critiques/critique-20261129T182555Z.md`](critiques/critique-20261129T182555Z.md).

## Verdict

⚠️ MINOR DRIFT

The spec covers every requirement, error type, setting, role, failure rule and delivery item in the request, and keeps its out-of-scope list. The spec departs from the request in four places. Each departure is recorded in the spec and has a stated reason. None of them removes a capability the request asks for in this feature or contradicts a constraint in the ADR. No remediation pass is needed.

## Findings

| Severity | Category | PRD reference | Spec reference | Description |
|---|---|---|---|---|
| Minor | changed | Request: "Task code reaches workers by reference"; ADR "Other": "tasks are sent by reference" | FR-025 | Functions defined in `__main__` are serialized by value, as Ray does. Importable code still goes by reference and the runner still ships no packages. The critique (P2) made this change so that scripts and notebooks work with only the runner setting changed (SC-002). This widens what works and keeps the request's constraint that workers need the same packages. Acceptable. |
| Minor | changed | Request: "no retries, no actor restarts"; "an actor with too many abandoned threads is replaced between runs" | FR-016, FR-019 | The spec forbids restarting or replacing a worker during a run, and fills a slot left empty by a dead or retired worker only at the start of a later run. The request says only that an actor with too many abandoned threads is replaced between runs. It does not say a dead actor's slot is refilled. The critique (E1) made this change to remove a contradiction between "no restarts" and "replaced between runs". The refill of a dead worker's slot at the next run goes slightly beyond the request, but it keeps the request's intent: no retries, no restart during a run, no task sent twice. Acceptable; the reviewer should confirm that refilling a dead worker's slot at the next run matches the intent of "no actor restarts". |
| Minor | added | Request: "`both` (default with no address)"; no default given for an address without a role | FR-009 | With an address and no role, the role defaults to `worker`. The request does not say what happens in this case, so this fills a gap rather than changing a requirement. The critique (E11) chose `worker` because a plain `ray.init(address)` behaves that way. Acceptable. |
| Minor | missing | Request: role `both` declares "every inventory site on the single node"; ADR "Settings and roles" | Assumptions, first bullet | The spec moves site declaration in role `both` to `002-site-placement`. The ADR's order of work lists "Ray resources per site" under 002, and declaring sites is a use of those resources, so the move is consistent with the ADR. In 001 the site is read and recorded on results but does not affect placement. Acceptable, but feature 002 must take on this item. |
| Minor | added | Request "Errors" lists four error types | FR-022 | The spec adds three error types: Operation task not registered on the worker, no node can run workers, and invalid runner setting. These follow from requirements the request already has (Operations, roles, settings). Not drift in scope. |
| Minor | added | Request: "Driver joins via `ray.init(address=...)`" | FR-010, US4 scenario 6 | The run fails when the engineer's machine is not a node of the cluster. This follows from joining as a Ray node with Ray Client out of scope. Not drift in scope. |
| Minor | added | Request: deadlines and timeouts are whole-run settings with code > config > env > default | FR-007 | The spec records that Nornir reads `per_host_timeout` and `timeout` before the run starts, so for a runner created in code these come from code and defaults only. This is a clarification of a Nornir constraint and must be documented. Not drift in scope. |
| Cosmetic | — | — | US4 and US5 acceptance scenarios | Scenario 6 is listed before scenario 5 in both stories. Numbering only. |

## Requirements checked with no drift

- Runs sync, async and Operations tasks unchanged, matching `ThreadedRunner` and `AsyncioRunner`: FR-001 to FR-004, SC-001.
- Registered as runner `ray`, sync and async, with streaming APIs: FR-004.
- Settings sources, per-host `ray` key with inheritance, and precedence: FR-005 to FR-007.
- Roles, address requirement, no fallback to local Ray, reuse and lifecycle of Ray: FR-008 to FR-011.
- Actor pool with default 4, many hosts per actor, stable assignment, connection reuse for the life of the driver process: FR-012 to FR-014, SC-003, SC-004.
- Failure isolation, actor death naming the node, cancellation, sync deadline behaviour: FR-015 to FR-019, SC-005.
- `ray` result attribute naming node, site and actor: FR-023.
- Adapter module and `dev/knowledge/nornir-private-api.md`: FR-024.
- CI on Python 3.10 and 3.14 against lowest and latest Ray, towncrier: FR-026, FR-027, SC-007.
- Out-of-scope list: Assumptions, last bullet, matches the request.
