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
