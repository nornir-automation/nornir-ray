# Contract: CI workflow and changelog

Covers FR-026, FR-027, SC-007 and constitution principle VII.

## CI workflow `.github/workflows/ci.yml`

Triggers: `push` to `main`, every `pull_request`.

Job `checks`, matrix:

| Axis | Values |
|------|--------|
| `python` | `3.10`, `3.14` |
| `ray` | `lowest`, `latest` |

`fail-fast: false`, so one failing cell does not hide the others.

Steps in each cell:

1. `actions/checkout`.
2. `astral-sh/setup-uv` with `python-version: ${{ matrix.python }}`.
3. `uv sync --locked` (installs the package and the dev group).
4. Select Ray:
   - `lowest`: `uv pip install "ray==2.60.1"` (the lower bound in `pyproject.toml`).
   - `latest`: `uv pip install --upgrade "ray>=2.60.1,<3"`.
5. Print the versions in use: `uv run --no-sync python -c "import ray, nornir; ..."`.
6. `uv run --no-sync ruff check` and `uv run --no-sync ruff format --check`.
7. `uv run --no-sync ty check`.
8. `uv run --no-sync pytest`, with a job timeout of 30 minutes.

`--no-sync` keeps the Ray version chosen in step 4.

Job `changelog`, on `pull_request` only:

1. `actions/checkout` with `fetch-depth: 0`.
2. `astral-sh/setup-uv`, `uv sync --locked`.
3. `uv run towncrier check --compare-with origin/${{ github.base_ref }}`.

A pull request that changes nothing a user sees can skip the check with the label
`skip-changelog` (condition on the job).

A pull request merges only when both jobs pass (constitution, development workflow). Branch
protection is set in GitHub, outside this repository.

## Towncrier

`pyproject.toml`:

```toml
[tool.towncrier]
directory = "changelog.d"
filename = "CHANGELOG.md"
start_string = "<!-- towncrier release notes start -->\n"
title_format = "## [{version}](https://github.com/opsmill/nornir-ray/tree/v{version}) - {project_date}"
issue_format = "[#{issue}](https://github.com/opsmill/nornir-ray/issues/{issue})"

[[tool.towncrier.type]]
directory = "added"
name = "Added"
showcontent = true
# ... changed, deprecated, removed, fixed, security, in that order
```

Files:

- `CHANGELOG.md` with a title and the start marker.
- `changelog.d/.gitkeep`.
- `changelog.d/+ray-runner.added.md` for this feature (an orphan fragment, since there is no
  issue number yet). Text: the runner `ray` runs Nornir sync and async tasks and Operations
  on Ray, with a pool of workers per node, sessions kept between runs, roles `both`,
  `server` and `worker`, and the `ray` attribute on results.

`towncrier` is added to the `dev` dependency group.
