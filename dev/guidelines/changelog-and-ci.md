# Changelog and CI Guidelines

## Overview

What every pull request must include for the changelog, what CI checks, and when a new
dependency needs an ADR.

<!-- Extracted from dev/specs/001-runner-core on 2026-12-02 -->

Sources: research R17 and `contracts/ci-and-changelog.md` of
[`dev/specs/001-runner-core`](../specs/001-runner-core/contracts/ci-and-changelog.md),
`.github/workflows/ci.yml`, `pyproject.toml` and `.specify/memory/constitution.md`
(principle VII).

## Changelog fragments

- Every pull request adds a towncrier fragment to `changelog.d/`. The `changelog` job runs
  `towncrier check` against the base branch and fails when no fragment is added.
- Name the fragment `<issue>.<type>.md`, or `+<name>.<type>.md` when there is no issue. Types,
  in the order of `CHANGELOG.md`: `added`, `changed`, `deprecated`, `removed`, `fixed`,
  `security`.
- A pull request that changes nothing a user sees can skip the check with the label
  `skip-changelog`.

## CI

`.github/workflows/ci.yml` runs on every push to `main` and every pull request.

Job `checks` runs in each cell of a matrix of Python `3.10` and `3.14` × Ray `lowest` (2.60.1,
the lower bound in `pyproject.toml`) and `latest` (the newest `<3`), with `fail-fast: false`:

1. `uv sync --locked`, then install the Ray version of the cell.
2. `ruff check` and `ruff format --check`.
3. `ty check`.
4. `pytest`, with a job timeout of 30 minutes.

Later steps use `uv run --no-sync`, so they keep the Ray version chosen for the cell.

Job `docs` runs `npm ci` and `npm run build` in `docs/`. The build fails when a page links to a
page or a heading that does not exist.

A pull request merges only when every job passes. Run the same checks locally before pushing:

```bash
uv run ruff check && uv run ruff format --check
uv run ty check
uv run pytest
```

When you change the lower bound of Ray in `pyproject.toml`, change the `lowest` version in
the workflow to match.

## Dependencies

- A new runtime dependency needs a recorded reason in `dev/adr/` (constitution, principle VII).
- A dev-only dependency, such as `towncrier`, does not need an ADR.
- Nornir stays pinned exactly to each 3.7 pre-release. Widening the pin needs an ADR
  (`AGENTS.md`).
