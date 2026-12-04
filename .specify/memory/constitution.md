# nornir-ray Constitution

## Core Principles

### I. Tasks Run Unchanged

Any Nornir task, sync or async, including Operations, MUST run on the Ray runner without
modification. Results, partial results and events MUST match what `ThreadedRunner` (sync) and
`AsyncioRunner` (async) produce for the same task, apart from the documented `ray` attribute on
each final result. Tests MUST compare the Ray runner with these runners for every behaviour they
share.

Rationale: users adopt the runner by changing one configuration line. Any task that needs
rewriting is a reason not to adopt it.

### II. Public Nornir API First

Code MUST use Nornir's public API wherever it covers the need. Where it does not, private Nornir
attributes and methods MAY be used only inside one adapter module in `src/nornir_ray/`, and every
such use MUST be listed in `dev/knowledge/nornir-private-api.md` with what it is for. No other
module may import or touch private Nornir names.

Rationale: Nornir 3.7 is a pre-release. Keeping private uses in one place limits the damage of an
upstream change and gives the planned upstream analysis a complete list.

### III. Test First, on a Real Ray (NON-NEGOTIABLE)

Every behaviour MUST have a failing test before the code that makes it pass. Tests that involve
Ray MUST run on a real local Ray instance with simulated tasks and simulated connections; mocking
Ray itself is not allowed. Tests against network devices MUST NOT be added to this repository;
they belong in `nornir-sandbox`.

Rationale: the risks of this project sit in Ray's behaviour (serialization, actor lifetime,
cancellation). Mocks would hide exactly those.

### IV. The User Runs the Production Cluster

The library MUST NOT provision, scale or manage a Ray cluster. In the `server` and `worker`
roles it connects to a cluster the user runs, at an address the user gives. In the `both` role,
for development, the runner MAY start and stop its own Ray on the local machine. When a cluster
role is configured and the cluster cannot be reached, the run MUST fail with
`RayClusterUnreachableError`; the runner MUST NOT fall back to local Ray.

Rationale: a silent fallback would make a broken production setup look like a working one.

### V. Clear Failures for Each Host

A failure MUST fail only the host it affects; one host's failure MUST NOT stop other hosts. Every
error MUST name what failed: the host, and where relevant the node, site or task. The runner MUST
NOT retry tasks or restart actors on its own.

Rationale: network automation runs touch real devices. Hidden retries can repeat changes, and
vague errors cost operators time.

### VI. Measured Claims Only

Any statement about performance, overhead or scale, in documentation, release notes or code
comments, MUST cite a benchmark result saved in the repository, with the setup it was measured on.

Rationale: the prototype made claims it never recorded results for. This project does not repeat
that.

### VII. Strict Quality Checks

Code MUST pass ruff (120-character lines) and ty type checking, and support Python 3.10 and
later. Nornir MUST be pinned to an exact 3.7 pre-release until 3.7.0 final ships. Every
user-facing change MUST carry a towncrier changelog fragment.

Rationale: a small library that others build automation on needs predictable behaviour across
the versions it claims to support.

## Technology and Compatibility Constraints

- Dependencies: Nornir 3.7 (exact pre-release pin, then `>=3.7,<4` from 3.7.0 final) and Ray
  `>=2.60.1,<3`. New runtime dependencies need a recorded reason in `dev/adr/`.
- The package is `nornir-ray`, imported as `nornir_ray`, with runner class `RayRunner` registered
  as `ray` through the `nornir.plugins.runners` entry point.
- Settings for the whole run come from Nornir's `runner.options`; settings for each host come
  from the inventory key `ray`. Code options win over configuration, which wins over
  `RAY_ADDRESS`, which wins over defaults.
- Credentials travel inside the Ray cluster, which is treated as a trusted boundary. The
  documentation MUST say so.
- Version 1.0 MUST NOT be released before Nornir 3.7.0 final.

## Development Workflow

- Features go through spec-kit (specify, plan, tasks, implement). Specs and plans MUST be checked
  against this constitution; any deviation MUST be justified in the plan's complexity section.
- Decisions that outlive a feature MUST be recorded as MADR records in `dev/adr/`
  (`nnnn-title.md`).
- CI on GitHub Actions MUST run ruff, ty and pytest on Python 3.10 and 3.14, against both the
  lowest and the latest supported Ray. A pull request merges only when CI passes.
- Releases are published to PyPI from a git tag, using trusted publishing.

## Governance

This constitution takes precedence over other project practices. Amendments are made by pull
request that updates this file; when an amendment changes a recorded decision, the same pull
request MUST add or supersede an ADR in `dev/adr/`. Reviews MUST check that changes comply with
these principles.

Versioning: MAJOR for removing or redefining a principle, MINOR for adding a principle or section
or materially expanding guidance, PATCH for wording and clarifications.

Runtime guidance for agents lives in `AGENTS.md`.

**Version**: 1.0.0 | **Ratified**: 2026-11-28 | **Last Amended**: 2026-11-28
