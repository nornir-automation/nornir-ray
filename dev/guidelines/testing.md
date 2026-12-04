# Testing Guidelines

## Overview

Rules for writing the tests of `nornir-ray`. Tests run on a real local Ray with simulated
devices; tests with lab devices stay in `nornir-sandbox` (ADR 0001, constitution principle III).

<!-- Extracted from dev/specs/001-runner-core on 2026-12-02 -->

Sources: research R16 of [`dev/specs/001-runner-core`](../specs/001-runner-core/research.md),
`tests/conftest.py`, the modules of `tests/sim/`, and the fixes made after the review of
`001-runner-core` (ADR 0002).

## Layout

| Path | Holds |
|------|-------|
| `tests/unit/` | Tests that never start Ray. They do not request the `ray_session` fixture |
| `tests/integration/` | Tests that run on the session Ray, through the `make_runner` fixture or a `TaskWorker` created directly |
| `tests/sim/` | Simulated connections, tasks, Operations and inventories, the `SessionCounter` actor, and the parity comparison helpers |

## Write the failing test first

Write the test, run it and see it fail, then write the code (`AGENTS.md`, constitution
principle III).

## Use the session Ray

- Request `ray_session` (or `make_runner`, which requests it) in any test that needs Ray. It
  starts one local Ray for the whole test session; runners use it as "Ray already running in
  the process", so they never stop it.
- Build runners with `make_runner(**options)`. The fixture closes every runner it built after
  the test, so the process-wide worker pools do not leak between tests (ADR 0007).
- Never call `ray.init` or `ray.shutdown` in a test that runs in the pytest process.

## Make simulated code reachable from workers

Workers are other processes. Code that a worker runs must be importable there:

- Put simulated tasks in an importable module under `tests/sim/`, not in the test file, so
  workers load them by reference.
- Register simulated connection plugins and Operations through the entry points written by
  `tests/sim/entry_points.py` (`nornir.plugins.connections`, `nornir.plugins.operations`,
  `nornir.plugins.operation_tasks`). The session puts that directory on `sys.path` in the
  driver and on `PYTHONPATH` of the Ray workers, so both sides find the same plugins.
- A test of a task defined in `__main__` runs in a subprocess (below).

## Count sessions and calls with `SessionCounter`

Simulated connections and tasks record each session they open and each call in the named Ray
actor `SessionCounter`. Read it from the test to check session reuse across processes. Request
the `session_counter` fixture, which resets the counts before and after the test.

## Run process-level behaviour in a subprocess

Run these tests in a new Python process, with the `run_script` fixture (it sets the session's
`PYTHONPATH` and `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0`) or with `subprocess.run([sys.executable, ...])`:

- Ray started and stopped by the runner;
- process exit and interruption (Ctrl-C) during a run;
- what importing `nornir_ray` changes in the process;
- roles `server` and `worker`, and the loss of a node. These use `ray.cluster_utils.Cluster`,
  each scenario with its own cluster (`tests/integration/test_roles.py`).

## Compare with the built-in runners

A change that affects results, partial results, failures, streams or processor events needs a
parity test: run the same simulated task through `ThreadedRunner` or `AsyncioRunner` and through
`RayRunner`, and compare host by host with the helpers in `tests/sim/compare.py`. The comparison
ignores the `ray` attribute and object identities.

## Keep Ray's files out of the shared temporary folder

- `RAY_ENABLE_UV_RUN_RUNTIME_ENV` must be `0` before `ray` is first imported. Ray reads it only
  then; when it is on under `uv run`, every Ray copies the project and its `.venv` (about
  300 MB) into its session folder. `tests/conftest.py` sets it at its top, before
  `import ray`. Keep it there, and set it in the environment of every subprocess that imports
  Ray (ADR 0002).
- The session fixture `ray_temp_dir` points `RAY_TMPDIR` at one new folder for the test session
  and removes it at the end. Ray started by test subprocesses inherits it. Keep the folder path
  short: Ray puts Unix socket paths in it, which are limited to about 100 characters.

## Private Nornir code

`tests/unit/test_private_api_boundary.py` fails when a module other than `_nornir_adapter.py`
uses private Nornir code, or when the adapter uses a private name that
[`dev/knowledge/nornir-private-api.md`](../knowledge/nornir-private-api.md) does not list. Add
the entry to that file when the adapter needs a new private name.

## Large inventories

Mark tests that run 1,000 hosts or more with `@pytest.mark.scale`, so a CI job can select or
skip them. They run in the default run.
