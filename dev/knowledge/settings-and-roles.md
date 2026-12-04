# Runner settings, roles and Ray ownership

## Overview

Where each runner setting comes from, the defaults and why they were chosen, what each role
does, and when the runner starts, connects to or stops Ray. The user-facing summary is in the
README sections "Runner options" and "Roles"; this file adds the reasons and the details that
contributors need.

<!-- Extracted from dev/specs/001-runner-core on 2026-12-02 -->

Sources: research R8 to R10 of [`dev/specs/001-runner-core`](../specs/001-runner-core/research.md),
ADR 0001, ADR 0002, and the docstrings of `src/nornir_ray/cluster.py` and
`src/nornir_ray/runner.py`.

## Settings sources

The runner reads each setting from the first of these sources that sets it:

1. Code: the keyword arguments given to `RayRunner(...)`. Only arguments that are not `None`
   count.
2. Configuration: `task.nornir.config.runner.options` when `config.runner.plugin == "ray"`,
   read at the first run.
3. `RAY_ADDRESS`, for `address` only.
4. The defaults.

When `InitNornir` builds the runner from its configuration (`nornir.init_nornir.load_runner`),
the options it receives count as the configuration layer only, so errors and
`RunnerSettings.sources` name `config`. The runner finds this out by inspecting the caller of
`__init__` (`built_from_configuration()` in the adapter module; see
[nornir-private-api.md](nornir-private-api.md)).

Validation errors raise `RunnerSettingsError` naming the option, the value and its source.
Unknown option names raise it at creation for the code layer, and at the first run for the
configuration layer.

`per_host_timeout` and `timeout` are read by Nornir core from `run_options` before the run
starts. For a runner created in code, they come from the code layer and the defaults only.

Host settings come from the inventory key `ray`, with Nornir's inheritance through groups and
defaults. `site` is its only key. With `site_key` set, the site is read from that data key
instead. Unknown keys under `ray` are logged at warning level and ignored, so inventories
written for later versions still run.

## Defaults

| Setting | Default | Reason |
|---------|---------|--------|
| `workers_per_node` | 4 | Spec FR-012 and ADR 0001 |
| `hosts_per_worker` | 16 | 4 workers × 16 = 64 hosts at once per node, the same order as `ThreadedRunner`'s 20 threads on one machine, with room on clusters. No performance claim is made (principle VI); the benchmark is feature 003 |
| `max_abandoned_calls` | 4 | Each worker keeps 4 spare threads, so its capacity is unchanged until it is replaced |
| `connect_timeout` | 10 s | Bounds the reachability check and `ray.init` for roles `server` and `worker`; keeps SC-006 (fail within 30 s) with margin |
| `worker_start_timeout` | 60 s | Time for new workers to report ready, on a loaded node |

## Roles and addresses

`role` defaults to `both` when no address is resolved, and to `worker` when an address is
resolved but no role is given. Research R10 marked the second default "Confirm": the spec fixes
the default only when there is no address, and `worker` keeps the behaviour of a plain
`ray.init(address)`.

The check of role against address runs at the first run, after the configuration is merged and
before any host starts:

- roles `server` and `worker` without an address raise `RunnerSettingsError`;
- role `both` with an address, from any source including `RAY_ADDRESS`, raises
  `RunnerSettingsError`, because the runner would not use the address. This check was added
  after the review of `001-runner-core`. With `RAY_ADDRESS` set in the environment, a script
  must use role `worker` or `server`, or unset the variable.

A role set in code with the address only in the configuration is valid.

## Connecting and owning Ray

Role `both`:

- When Ray is already initialized in the process, the runner uses it and never stops it.
- Otherwise it calls `ray.init(address="local", include_dashboard=False)`, so a new Ray starts
  on this machine even when the machine has joined a cluster. The runner records that it owns
  this Ray and registers an `atexit` shutdown.

Roles `server` and `worker`:

- When Ray is already initialized with the configured address, the runner uses it. With another
  address, the run fails with `RunnerSettingsError`.
- Otherwise the runner checks that the address accepts TCP connections, then calls
  `ray.init(address=...)` in a helper thread, both within `connect_timeout`. Any failure raises
  `RayClusterUnreachableError` naming the address. The runner never falls back to a local Ray
  (principle IV).
- The runner disconnects when its last open runner closes. It never stops the cluster.

Nodes that run workers are the live nodes with at least one CPU. In role `server` the driver's
own node is left out. When no node qualifies, the run fails with `NoWorkerNodeError` before any
host starts.

Ray started or connected by the runners stops when the last open `RayRunner` of the process
closes, or at process exit (ADR 0007).

### The keeper thread

Ray's processes receive `SIGKILL` when the thread that started them ends (Ray sets
`PR_SET_PDEATHSIG` on Linux). A first run outside the main thread, such as the first async run
(started through `asyncio.to_thread`) or a run from `nr.submit`, would therefore lose its Ray
when that thread ends. In that case the runner starts the local Ray from `_LocalRayKeeper`, a
daemon thread that lives until the runners stop that Ray.

### Ray's uv runtime environment

`nornir_ray/__init__.py` sets `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` with `os.environ.setdefault`
before any module imports Ray, so that under `uv run` workers use the driver's environment.
Ray reads the variable only when `ray` is first imported. See ADR 0002.

## Not used

The prototype's private Ray parameter `ray.init(_node_ip_address=...)` is not used. If a lab
setup needs it, that is a later decision.
