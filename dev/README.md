# Developer reference

Durable reference for contributors and agents: decisions, conventions, how-to guides and
domain knowledge. Read the files on demand.

## Current ADRs

- [0001-first-release-scope-and-runner-design.md](adr/0001-first-release-scope-and-runner-design.md) - Scope of the first release and shape of the runner
- [0002-turn-off-ray-uv-runtime-env-at-import.md](adr/0002-turn-off-ray-uv-runtime-env-at-import.md) - `RAY_ENABLE_UV_RUN_RUNTIME_ENV=0` is set when `nornir_ray` is imported
- [0003-run-hosts-through-nornir-runners-with-a-driver-stand-in.md](adr/0003-run-hosts-through-nornir-runners-with-a-driver-stand-in.md) - Hosts run through Nornir's own runners, with a stand-in task on the driver
- [0004-operations-select-on-the-driver-and-reach-workers-by-name.md](adr/0004-operations-select-on-the-driver-and-reach-workers-by-name.md) - Operations select their task on the driver and reach workers by name
- [0005-async-worker-actor-serves-many-hosts.md](adr/0005-async-worker-actor-serves-many-hosts.md) - One async Ray actor per worker slot serves many hosts
- [0006-runner-never-ships-code.md](adr/0006-runner-never-ships-code.md) - The runner never sends code; workers need the driver's packages
- [0007-process-wide-ray-connection-and-shared-pools.md](adr/0007-process-wide-ray-connection-and-shared-pools.md) - One Ray connection and shared worker pools per process

## Current Guidelines

- [testing.md](guidelines/testing.md) - How to write tests on a real local Ray with simulated devices
- [changelog-and-ci.md](guidelines/changelog-and-ci.md) - Changelog fragments, CI checks and when a dependency needs an ADR

## Current Guides

- [spec-kit.md](guides/spec-kit.md) - Spec-kit installation

## Current Knowledge

- [runner-architecture.md](knowledge/runner-architecture.md) - How a host's task runs on a worker and is recorded on the driver
- [cancellation-and-deadlines.md](knowledge/cancellation-and-deadlines.md) - Cancellation, deadlines, interruption and worker replacement
- [settings-and-roles.md](knowledge/settings-and-roles.md) - Settings sources, defaults, roles and Ray ownership
- [prototype.md](knowledge/prototype.md) - The prototype in `nornir-sandbox` and what carried over
- [nornir-private-api.md](knowledge/nornir-private-api.md) - Each use of private Nornir code and why

## Preserved Specs

- [001-runner-core](specs/001-runner-core/spec.md) - Ray runner core (extracted 2026-12-02)
