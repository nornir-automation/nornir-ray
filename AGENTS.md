# AGENTS.md

Instructions for AI coding agents working in this repository. This file is the single
source of truth: `CLAUDE.md` imports it, and Codex reads it directly.

## Project

`nornir-ray` is a Python library that provides a Nornir runner plugin. The runner runs
each host's task on a Ray cluster instead of a local thread pool.

- Targets Nornir `3.7.0b1` (exact pin in `pyproject.toml`). The 3.7 pre-releases add the
  runner capabilities this plugin depends on. Do not widen the pin without a decision
  recorded in `dev/adr/`.
- A prototype exists on another branch. See `dev/knowledge/prototype.md`. Treat it as
  reference material, not as code to copy: this repository restarts from specifications.

## Commands

```bash
uv sync                                    # install the package and dev tools
uv run pytest                              # run the tests
uv run ruff check && uv run ruff format --check
uv run ty check                            # type checking on src/ and tests/
```

The documentation site, from `docs/`:

```bash
npm ci && npm run build                    # build the site; fails on a broken link
npm start                                  # serve the site locally
```

## Repository layout

| Path | Holds |
|------|-------|
| `src/nornir_ray/` | The library |
| `tests/` | Pytest tests |
| `docs/` | User documentation, a Docusaurus site; the pages are in `docs/docs/` |
| `specs/` | Spec-kit feature directories (`spec.md`, `plan.md`, `tasks.md`) |
| `.specify/` | Spec-kit engine, templates and the project constitution |
| `.agents/skills/` | Skills for every agent; `.claude/skills` is a symlink to it |
| `.agents/commands/`, `.agents/rules/` | Commands and rules shared by every agent |
| `.codex/` | Codex-only configuration |
| `dev/adr/` | Decision records, MADR format, named `nnnn-title.md` |
| `dev/guides/` | How-to guides for contributors |
| `dev/guidelines/` | Conventions and standards |
| `dev/knowledge/` | Domain knowledge, read on demand |

Edit shared skills, commands and rules under `.agents/`, never through the `.claude/`
symlinks.

## Specification workflow

New features go through spec-kit before code is written:

1. `/speckit-specify` writes `specs/<nnn>-<name>/spec.md` on a new branch.
2. `/speckit-clarify` resolves open questions in the spec.
3. `/speckit-plan` writes the technical plan.
4. `/speckit-tasks` breaks the plan into tasks.
5. `/speckit-implement` builds the tasks.

`/speckit-opsmill-prep` runs steps 1 to 4 with a critique and an alignment check.
`/speckit-opsmill-implement` runs step 5 in chunks with a review.
`/speckit-opsmill-extract` moves lasting decisions and knowledge from a finished spec into
`dev/`.

Every spec and plan is checked against `.specify/memory/constitution.md`.

## Conventions

- Python 3.10 and later. Ruff with a 120-character line length. Type checking with ty.
- Write the failing test first, then the code.
- Record decisions that outlive a feature as ADRs in `dev/adr/`.
- When a change alters what a user observes, update the pages in `docs/docs/` and the README.
