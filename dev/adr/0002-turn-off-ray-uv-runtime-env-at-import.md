---
status: accepted
date: 2026-11-30
decision-makers: Damien Garros
---

# Turn off Ray's uv runtime environment when `nornir_ray` is imported

## Context and problem statement

When a driver runs under `uv run`, Ray copies the project directory, including `.venv`, into
the session folder of each Ray it starts, and builds a separate uv environment for each worker.
The variable `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` turns this off, so workers use the driver's
environment.

Research R9 of `dev/specs/001-runner-core/research.md` decided that the runner sets this variable
just before `ray.init`, "so importing the package changes nothing". The review of
`001-runner-core` found that this has no effect: Ray reads the variable once, when `ray` is
first imported, and `nornir_ray` imports Ray before any run. In the test suite, the same
mistake made each test Ray session copy the project's `.venv` (about 300 MB each), which filled
the `/tmp` disk quota (`dev/specs/001-runner-core/opsmill-implement-report.md`, "Review findings").

## Decision drivers

- SC-002: an engineer switches an existing Nornir script to the Ray runner by changing the
  runner setting only, with no other step.
- Use only public Ray interfaces (the implementation report records that no private Ray code is
  used).
- Change as little process-wide state as possible when the package is imported (research R9).

## Considered options

- Set the variable with `os.environ.setdefault` in `nornir_ray/__init__.py`, before any module
  of the package imports Ray.
- Change Ray's internal constant `ray._private.ray_constants.RAY_ENABLE_UV_RUN_RUNTIME_ENV` at
  connect time.
- Keep research R9 as it is, and document that users running under `uv run` must set the
  variable themselves.

## Decision outcome

Chosen option: set the variable in `nornir_ray/__init__.py`, because it is the only option that
works without a step from the user (SC-002) and uses no private Ray code. It reverses the part
of research R9 that keeps the package import free of side effects; the rest of R9 is unchanged.

### Consequences

- Good, because scripts run under `uv run` start workers in the driver's environment, and Ray
  session folders no longer hold a copy of `.venv`.
- Good, because a value the user set is kept (`setdefault`), so a user who wants Ray's uv
  runtime environment can still set `RAY_ENABLE_UV_RUN_RUNTIME_ENV=1`.
- Bad, because importing `nornir_ray` changes the environment of the process, and of every
  process it starts, also when the Ray runner is never used.
- Bad, because the setting has no effect when the script imports Ray before `nornir_ray`. Then
  the user must set the variable before starting the script.

### Confirmation

`tests/unit/test_package.py` imports `nornir_ray` in a new Python process and checks that Ray
read the variable as off, and that a value set by the user is kept.

## More information

- Ray's comment on the variable: `ray/_private/ray_constants.py`.
- Revisit when Ray reads the variable at `ray.init` time, or offers a public `ray.init`
  argument for it; the setting can then move back to connect time, as research R9 intended.
