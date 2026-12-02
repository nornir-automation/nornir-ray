# Feature Specification: Ray runner core

**Feature Branch**: `001-runner-core`

**Created**: 2026-11-28

**Status**: Extracted

**Input**: User description: "001-runner-core: RayRunner, a Nornir 3.7 runner plugin (registered as runner `ray`) that runs Nornir tasks on Ray." Full description and decisions: `dev/adr/0001-first-release-scope-and-runner-design.md`.

## User Scenarios & Testing *(mandatory)*

The users are network automation engineers who already run Nornir tasks with the built-in
threaded or asyncio runners, and who want to run the same tasks across more machines, or keep
device sessions open between runs.

### User Story 1 - Run an existing sync task on Ray with no setup (Priority: P1)

An engineer has a Nornir script that runs a sync task against their inventory. They install the
library, set the runner to `ray` in their Nornir configuration, and run the script unchanged. The
runner starts Ray on their machine, runs the task for every host, and stops Ray when the script
exits. The results are the same as with the threaded runner.

**Why this priority**: it is the smallest change that proves the library is worth adopting: one
configuration line, no cluster, the same results.

**Independent Test**: run a set of simulated sync tasks with the threaded runner and with the Ray
runner in its default role, and compare results, partial results and events host by host.

**Acceptance Scenarios**:

1. **Given** a Nornir configuration with `runner.plugin: ray` and no address, **When** the
   engineer runs a sync task, **Then** every host's result, partial results and failure state
   match the threaded runner's for the same task and inventory.
2. **Given** no Ray running on the machine, **When** the first run starts, **Then** the runner
   starts Ray on the machine without any user action, and stops it when the process exits or
   when the engineer closes the runner.
3. **Given** the engineer's code already started Ray in the same process, **When** the run
   starts, **Then** the runner uses that Ray and leaves it running afterwards.

---

### User Story 2 - Run async tasks and Operations on Ray (Priority: P1)

The engineer runs async tasks, and Nornir 3.7 Operations, through the same runner, and gets the
same results as with the asyncio runner.

**Why this priority**: Nornir 3.7 users write async tasks and Operations; a runner that supports
only sync tasks covers half of them.

**Independent Test**: run simulated async tasks and Operations with the asyncio runner and with
the Ray runner, and compare results and events host by host.

**Acceptance Scenarios**:

1. **Given** an async task, **When** it runs through the Ray runner, **Then** results, partial
   results and events match the asyncio runner's.
2. **Given** an Operation registered through Nornir's entry points, **When** it runs through the
   Ray runner, **Then** each host runs the task and input that Nornir selects for it, and its
   result passes the Operation's output check, as with the built-in runners.
3. **Given** an Operation whose task was registered only at runtime in the driver process,
   **When** it runs through the Ray runner, **Then** the affected hosts fail with an error that
   explains the task must be registered through an entry point to reach the workers.

---

### User Story 3 - Keep device sessions open between runs (Priority: P2)

The engineer's long-running process, such as a service or a notebook, runs several tasks one
after another against the same hosts. The second and later runs reuse the device sessions
opened by the first run instead of opening new ones.

**Why this priority**: session reuse is one of the two reasons to choose this runner over the
built-in ones.

**Independent Test**: run two tasks in a row against simulated hosts whose connection plugin
counts how many times each host opens a session.

**Acceptance Scenarios**:

1. **Given** a first run that opened a session for each host, **When** a second run targets the
   same hosts in the same process, **Then** no host opens a new session.
2. **Given** a host whose session was marked broken, **When** the next run reaches that host,
   **Then** the runner opens a new session for it, and only for it.
3. **Given** a large inventory, **When** it runs, **Then** each machine runs a fixed number of
   worker processes for the tasks, set by the engineer, and that number does not grow with the
   number of hosts.

---

### User Story 4 - Run on a production cluster (Priority: P2)

The engineer's team runs a Ray cluster, and the engineer's machine is a node of that cluster
(started with `ray start --address=...`). The engineer sets the cluster address and the role of
their machine in the Nornir configuration, and their machine either only coordinates the run
(`server`) or also runs tasks (`worker`).

**Why this priority**: production use needs more than one machine, but it builds on stories 1
to 3.

**Independent Test**: start a multi-node Ray on one machine, point the runner at it in each role,
and check where each host ran and that no Ray was started locally.

**Acceptance Scenarios**:

1. **Given** role `server` and a reachable address, **When** a run starts, **Then** no task runs
   on the engineer's machine.
2. **Given** role `worker` and a reachable address, **When** a run starts, **Then** tasks may run
   on the engineer's machine as well as on the other nodes.
3. **Given** role `server` or `worker` and an unreachable address, **When** a run starts,
   **Then** the run fails before any host starts, with an error that names the address, and no
   local Ray is started.
4. **Given** role `server` or `worker` with no address in code, configuration or the
   environment, **When** the runner is created, or at the latest when the first run starts,
   **Then** it fails before any host starts with an error saying an address is required. A
   role set in code with the address set only in the configuration is valid.
6. **Given** role `server` or `worker` and a machine that is not a node of the cluster,
   **When** a run starts, **Then** the run fails before any host starts with an error that
   names the address and says the machine must be a node of the cluster.
5. **Given** a setting in the code, a different value in the Nornir configuration and a third in
   the environment, **When** the runner resolves its settings, **Then** the code value wins,
   then the configuration, then the environment, then the default.

---

### User Story 5 - Clear failures, cancellation and deadlines (Priority: P2)

When a task fails, a worker dies, a run is cancelled or a host passes its deadline, the engineer
sees exactly which hosts were affected and why, and the other hosts are not disturbed.

**Why this priority**: network automation touches real devices; unclear or repeated actions are
costly.

**Independent Test**: inject each failure type into simulated tasks and check each host's result.

**Acceptance Scenarios**:

1. **Given** a task that raises an exception on one host, **When** the run completes, **Then**
   that host's result carries the original exception type and message, and every other host
   completes normally.
2. **Given** a worker process that dies during a run, **When** the run completes, **Then** each
   host it was serving fails with an error that names the host and the node, no task is retried,
   and the other hosts complete normally.
3. **Given** a running task that is cancelled, **When** cancellation takes effect, **Then** sync
   tasks stop at their next checkpoint, async tasks stop at the call they are waiting on, and the
   hosts' sessions stay open for the next run.
4. **Given** a sync task blocked past its host's deadline, **When** the deadline passes, **Then**
   that host fails with a deadline error, later output from the blocked call is discarded, the
   host's session is reopened on the next run, and the other hosts served by the same worker are
   not affected.
6. **Given** an async task past its host's deadline, **When** the deadline passes, **Then** that
   host fails with a deadline error, the task stops at the call it is waiting on, and the host's
   session stays open for the next run.
5. **Given** a task or argument that cannot be sent to the workers, **When** the run starts,
   **Then** the run fails before any host starts, with an error that names the task and the
   reason.

---

### User Story 6 - See where each host ran (Priority: P3)

The engineer looks at a host's result and sees which machine, site and worker ran it, to check
the setup or debug a failure.

**Why this priority**: useful for operations and debugging, but not needed to get results.

**Independent Test**: run a task and read the location from each host's final result.

**Acceptance Scenarios**:

1. **Given** a completed run, **When** the engineer reads a host's final result, **Then** it
   names the node, the site (empty when the host has none) and the worker that ran it.

### Edge Cases

- An inventory with zero hosts: the run completes with an empty result and starts no workers.
- More hosts than worker slots: hosts wait for a free slot; none is dropped.
- The same host in two runs started concurrently in one process: the runs do not share the
  host's session at the same time.
- A worker is added or removed between runs: only the hosts assigned to that worker move to
  another worker.
- A worker collects many deadline-abandoned calls: it is replaced between runs, and its hosts
  open new sessions on the next run.
- The process exits while a run is in progress: Ray started by the runner is stopped; Ray started
  by the engineer's code is left running.
- An exception type that cannot be rebuilt on the driver: the host fails with an error that keeps
  the original type name and message.

## Requirements *(mandatory)*

### Functional Requirements

**Compatibility**

- **FR-001**: The runner MUST run any Nornir sync task without changes to the task, producing the
  same results, partial results, failure states and events as the threaded runner.
- **FR-002**: The runner MUST run any Nornir async task without changes, producing the same
  results, partial results, failure states and events as the asyncio runner.
- **FR-003**: The runner MUST run Nornir 3.7 Operations: each host runs the task and input Nornir
  selects for it, and the Operation's output check applies.
- **FR-004**: The runner MUST be usable through Nornir's standard runner selection, under the
  name `ray`, in both sync and async runs, and with Nornir's streaming run APIs.

**Settings**

- **FR-005**: Settings for the whole run MUST be readable from Nornir's runner options in the
  configuration and MUST be accepted as options in code: address, role, workers per node,
  deadlines and timeouts, and the inventory key that holds the site.
- **FR-006**: Settings for each host MUST be read from the inventory key `ray`, with Nornir's
  normal inheritance from groups and defaults.
- **FR-007**: When a setting is given in more than one place, the order MUST be: code, then
  Nornir configuration, then the `RAY_ADDRESS` environment variable (address only), then the
  built-in default. Exception: Nornir reads the deadlines (`per_host_timeout`, `timeout`) before
  the run starts, so for a runner created in code they come from the code and the defaults
  only; the documentation MUST say so.

**Roles and cluster connection**

- **FR-008**: The runner MUST support three roles: `both` (the runner manages Ray on the local
  machine and runs tasks there), `server` (the local machine coordinates only), and `worker` (the
  local machine joins the cluster and also runs tasks).
- **FR-009**: When no address is set, the role MUST default to `both`. When an address is set and
  no role is given, the role MUST default to `worker`.
- **FR-010**: Roles `server` and `worker` MUST require an address and MUST fail before any host
  starts when the cluster cannot be reached, or when the engineer's machine is not a node of
  that cluster. The runner MUST NOT fall back to local Ray and MUST NOT start a Ray node in
  these roles. The documentation MUST say that the machine must be a node of the cluster.
- **FR-011**: In role `both`, the runner MUST start Ray when needed and stop it at process exit or
  when the runner is closed. If Ray is already running in the process, the runner MUST use it and
  MUST NOT stop it.

**Workers and sessions**

- **FR-012**: Each node MUST run a pool of task workers whose size the engineer sets (default 4).
  Each worker MUST serve many hosts, running sync tasks concurrently and async tasks concurrently.
- **FR-013**: Each host MUST be assigned to a worker by a rule that depends only on the host and
  the available workers, so a host keeps the same worker between runs and moves only when its
  worker leaves or a worker is added.
- **FR-014**: Within one process, a host's device sessions MUST stay open between runs and be
  reused, until the session is marked broken, the worker is replaced, or the process exits.

**Failures, cancellation and deadlines**

- **FR-015**: A failure on one host MUST NOT stop or change the outcome of other hosts.
- **FR-016**: The runner MUST NOT retry a task, MUST NOT send a task twice for the same host
  and run, and MUST NOT restart or replace a worker during a run. A worker slot left empty by
  a dead worker, or by a worker retired under FR-019, MUST be filled only at the start of a
  later run.
- **FR-017**: When a worker dies, each host it was running MUST fail with an error naming the host
  and the node.
- **FR-018**: Cancellation MUST keep workers and sessions: sync tasks stop at their next
  checkpoint and async tasks stop at the call they are waiting on.
- **FR-019**: A sync host that passes its deadline MUST fail with a deadline error; its blocked
  call is abandoned and its output discarded; its session is reopened on the next run. A worker
  whose number of abandoned calls passes a set limit MUST be replaced at the start of a later
  run. An async host that passes its deadline MUST fail with a deadline error, stop at the call
  it is waiting on, and keep its session.
- **FR-020**: A task or argument that cannot be sent to the workers MUST fail the run before any
  host starts, with an error naming the task and the reason. An Operation input built for one
  host that cannot be sent MUST fail only that host, with the same error.
- **FR-021**: An exception raised by a task on a worker MUST reach the driver with its original
  type when it can be rebuilt, and otherwise with its original type name and message.
- **FR-022**: The errors the runner raises MUST be distinct, documented types: task cannot be
  sent, cluster unreachable, worker died, remote task error, Operation task not registered on
  the worker, no node can run workers, and invalid runner setting.

**Results**

- **FR-023**: Each host's final result MUST carry one documented attribute, `ray`, naming the
  node, site and worker that ran it.

**Code and delivery**

- **FR-024**: All use of private Nornir code MUST be confined to one adapter module, with each use
  listed in `dev/knowledge/nornir-private-api.md`.
- **FR-025**: Task code importable from a module MUST reach workers by reference; functions
  defined in `__main__` (scripts, notebooks) are serialized by value, as Ray does. The runner
  MUST NOT ship packages. The documentation MUST state that workers need the same packages
  installed as the driver.
- **FR-026**: The repository MUST have a CI workflow that runs lint, type checks and tests on
  Python 3.10 and 3.14, against the lowest and the latest supported Ray.
- **FR-027**: The repository MUST have a towncrier changelog set up, and this feature MUST add
  its own changelog fragment.

### Key Entities

- **Runner settings**: address, role, workers per node, deadlines and timeouts, site key; with
  their source (code, configuration, environment, default).
- **Host settings**: the values under a host's `ray` inventory key; in this feature only `site`,
  which is recorded in results but does not yet affect placement.
- **Task worker**: a long-lived process on a node that serves many hosts and keeps their sessions
  open; identified by node and worker identity.
- **Host assignment**: the mapping from each host to its worker for the life of the process.
- **Run location**: the node, site and worker recorded on each host's final result.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: For every task in the comparison test set (sync, async and Operations), 100% of
  hosts have the same results, partial results, failure states and events on the Ray runner as on
  the matching built-in runner.
- **SC-002**: An engineer with an existing Nornir script switches it to the Ray runner by changing
  only the runner setting, with no other installation or setup step beyond installing the
  library.
- **SC-003**: On a second run in the same process against the same 1,000 simulated hosts, zero
  hosts open a new session.
- **SC-004**: A run against 2,000 simulated hosts on one machine completes using a number of task
  worker processes equal to the configured pool size, regardless of the number of hosts.
- **SC-005**: In the failure test set (task exception, worker death, cancellation, deadline,
  unsendable task), 100% of affected hosts report an error naming the host and the cause, and
  0 unaffected hosts change outcome.
- **SC-006**: With an unreachable cluster address, the run fails within 30 seconds and runs no
  task.
- **SC-007**: CI passes on Python 3.10 and 3.14 against the lowest and the latest supported Ray.

## Assumptions

- Placement by site is the next feature (`002-site-placement`). In this feature the site is read
  and recorded on results but hosts may run on any worker; role `both` does not yet declare sites.
- Workers have the same Python packages installed as the driver; the runner does not ship code.
- The Ray cluster is a trusted boundary; host credentials and the Nornir configuration travel
  inside it.
- In roles `server` and `worker`, the engineer's machine is already a node of the cluster
  (`ray start --address=...`). Connecting from outside the cluster needs Ray Client, which is
  out of scope.
- Defaults the plan will fix: the size of each worker's sync thread pool, the limit of abandoned
  calls before a worker is replaced, and the timeouts for connecting to a cluster.
- Operations tasks registered only at runtime in the driver process cannot reach workers; only
  entry-point registrations are supported.
- Tests use simulated tasks and simulated connections on a real local Ray (constitution
  principle III); behaviour against real devices is checked in `nornir-sandbox`.
- Out of scope: placement by site, balanced placement, benchmark, documentation site, reuse of
  workers across driver processes, credential lookup on workers, Ray Client.
