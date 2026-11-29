# Implementation ledger

Base commit: 352ddfe29cf71d6b505a9ebe49bdbb891fb1465a

## Chunk: Phase 1: Setup (shared infrastructure)

| Task | Outcome | Reason when not done |
|------|---------|----------------------|
| T001 | ✅ done | |
| T002 | ✅ done | |
| T003 | ✅ done | |
| T004 | ✅ done | |

Decisions worth flagging:
- Added `specs` to ruff `extend-exclude` in `pyproject.toml`. Without it, `ruff format --check` fails on a Python block in `specs/001-runner-core/contracts/public-api.md`, which would fail CI step 6. The spec documents are design material, not code.
- `towncrier>=24.8` is the lower bound in the `dev` group; `uv lock` resolved towncrier 26.9.0.
- The phase checkpoint `uv run towncrier check` fails for now with "No new newsfragments found on this branch", because the feature fragment `changelog.d/+ray-runner.added.md` belongs to T073. The configuration was verified with `uv run towncrier build --draft --version 0.1.0` and a temporary fragment (removed afterwards), which rendered the release title, link and "Added" section.
- The CI workflow cannot run locally; its YAML was parsed to confirm the two jobs `checks` and `changelog`. It runs on GitHub Actions once the branch is pushed.

Lint and format: `uv run ruff check` passes, `uv run ruff format --check` passes (18 files), `uv run ty check` passes, `uv sync --locked` passes.

| Test id | Type (unit/integration/e2e) | Run command | Passed at (ISO 8601) | Environment context | Verbatim pass line |
|---------|-----------------------------|-------------|----------------------|---------------------|--------------------|
| tests/unit/test_package.py::test_package_exposes_version (moved from tests/test_package.py) | unit | `uv run pytest tests/unit/test_package.py -v` | 2026-11-29T19:56:37Z | Python 3.14.6, uv venv | `tests/unit/test_package.py::test_package_exposes_version PASSED` |

## Chunk: Phase 2: Foundational (blocking prerequisites), part 1: Simulation helpers and Ray fixture

Phase 2 has 21 unticked tasks, so this chunk takes its first sub-section (T005 to T010). The tests and the code of the pure modules (T011 to T025) are left for the next chunk.

| Task | Outcome | Reason when not done |
|------|---------|----------------------|
| T005 | ✅ done | |
| T006 | ✅ done | |
| T007 | ✅ done | |
| T008 | ✅ done | |
| T009 | ✅ done | |
| T010 | ✅ done | |

Decisions worth flagging:
- The async simulated connection is registered as `sim_async` under the entry-point group `nornir.plugins.capability_connections`, not under `nornir.plugins.connections` as T008 names. Nornir 3.7.0b1 opens async connections only through the capability register (`Host.aopen_connection`), and a name in both registers is rejected as ambiguous. The sync plugin stays `sim` under `nornir.plugins.connections`.
- A broken session is marked from the driver with `sim.counter.mark_broken(host)`, which stores the mark in `SessionCounter`. The helpers `sim.connection.get_session` / `aget_session`, used by the tasks `use_connection` / `ause_connection`, then close the open session with the public `Host.close_connection` / `aclose_connection` and open a new one. A host data flag could not work, because the worker keeps its own copy of the host.
- `SessionCounter` is a detached named actor in the namespace `nornir-ray-tests`, and each process keeps its handle. A non-detached named actor was destroyed when the handle that created it went out of scope, so the counter lost its records.
- `sim.compare` compares a failed result whose `result` is a traceback by the traceback's last line (`ValueError: boom`). The frames name the files and lines of the process that ran the task, so they cannot match between local and remote runs.
- Two smoke-test modules were added to show that the helpers work. `tests/unit/test_sim_helpers.py` runs without Ray. `tests/integration/test_sim_ray.py` runs on the session Ray and covers the counter, the sync and async connections, broken sessions, a Ray worker loading the simulated plugins, and the subprocess helper. No task in `tasks.md` names these modules.
- `sim_entry_points` is a session `autouse` fixture, so Nornir finds the simulated plugins in every test. Only tests that request `ray_session` start Ray.
- Each run in a comparison test needs its own `Nornir` object. A later run of the same object skips the hosts that failed in an earlier run (`on_failed=False`).

Lint and format: `uv run ruff check` passes, `uv run ruff format --check` passes (27 files), `uv run ty check` passes.

| Test id | Type (unit/integration/e2e) | Run command | Passed at (ISO 8601) | Environment context | Verbatim pass line |
|---------|-----------------------------|-------------|----------------------|---------------------|--------------------|
| tests/unit/test_sim_helpers.py::test_entry_points_advertise_the_simulated_connections | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_entry_points_advertise_the_simulated_connections PASSED [ 57%]` |
| tests/unit/test_sim_helpers.py::test_render_entry_points_writes_empty_groups | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_render_entry_points_writes_empty_groups PASSED [ 64%]` |
| tests/unit/test_sim_helpers.py::test_make_nornir_builds_hosts_groups_and_defaults | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_make_nornir_builds_hosts_groups_and_defaults PASSED [ 71%]` |
| tests/unit/test_sim_helpers.py::test_identical_runs_compare_equal | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_identical_runs_compare_equal PASSED [ 78%]` |
| tests/unit/test_sim_helpers.py::test_different_runs_are_reported | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_different_runs_are_reported PASSED  [ 85%]` |
| tests/unit/test_sim_helpers.py::test_failed_traceback_is_compared_by_its_last_line | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_failed_traceback_is_compared_by_its_last_line PASSED [ 92%]` |
| tests/unit/test_sim_helpers.py::test_unpicklable_error_cannot_be_pickled | unit | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, uv venv | `tests/unit/test_sim_helpers.py::test_unpicklable_error_cannot_be_pickled PASSED [100%]` |
| tests/integration/test_sim_ray.py::test_sync_sessions_are_counted_reused_and_reopened_when_broken | integration | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, session local Ray (`address="local"`) | `tests/integration/test_sim_ray.py::test_sync_sessions_are_counted_reused_and_reopened_when_broken PASSED [  7%]` |
| tests/integration/test_sim_ray.py::test_async_sessions_are_counted_reused_and_reopened_when_broken | integration | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, session local Ray | `tests/integration/test_sim_ray.py::test_async_sessions_are_counted_reused_and_reopened_when_broken PASSED [ 14%]` |
| tests/integration/test_sim_ray.py::test_calls_are_counted_per_host | integration | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, session local Ray | `tests/integration/test_sim_ray.py::test_calls_are_counted_per_host PASSED [ 21%]` |
| tests/integration/test_sim_ray.py::test_async_tasks_compare_equal_between_identical_runs | integration | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, session local Ray | `tests/integration/test_sim_ray.py::test_async_tasks_compare_equal_between_identical_runs PASSED [ 28%]` |
| tests/integration/test_sim_ray.py::test_ray_worker_loads_the_simulated_plugins_and_reaches_the_counter | integration | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, session local Ray | `tests/integration/test_sim_ray.py::test_ray_worker_loads_the_simulated_plugins_and_reaches_the_counter PASSED [ 35%]` |
| tests/integration/test_sim_ray.py::test_subprocess_sees_the_simulated_plugins | integration | `uv run pytest tests -v` | 2026-11-29T20:02:27Z | Python 3.14.6, Ray 2.60.1, subprocess with the session `PYTHONPATH` | `tests/integration/test_sim_ray.py::test_subprocess_sees_the_simulated_plugins PASSED [ 42%]` |
