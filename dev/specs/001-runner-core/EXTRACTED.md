# Extraction Record

**Extracted on**: 2026-12-02
**Extracted by**: speckit.opsmill.extract

## ADRs Created

- [dev/adr/0003-run-hosts-through-nornir-runners-with-a-driver-stand-in.md](../../adr/0003-run-hosts-through-nornir-runners-with-a-driver-stand-in.md) (from R1)
- [dev/adr/0004-operations-select-on-the-driver-and-reach-workers-by-name.md](../../adr/0004-operations-select-on-the-driver-and-reach-workers-by-name.md) (from R2)
- [dev/adr/0005-async-worker-actor-serves-many-hosts.md](../../adr/0005-async-worker-actor-serves-many-hosts.md) (from R3)
- [dev/adr/0006-runner-never-ships-code.md](../../adr/0006-runner-never-ships-code.md) (from R11)
- [dev/adr/0007-process-wide-ray-connection-and-shared-pools.md](../../adr/0007-process-wide-ray-connection-and-shared-pools.md) (from R15)

ADR 0002 was written during the review of this feature, before the extraction (it supersedes
part of R9).

## Knowledge Updated

- [dev/knowledge/runner-architecture.md](../../knowledge/runner-architecture.md) (new file; from R1 to R5, R11 to R14, `data-model.md`, `contracts/worker-protocol.md`)
- [dev/knowledge/cancellation-and-deadlines.md](../../knowledge/cancellation-and-deadlines.md) (new file; from R6 to R8)
- [dev/knowledge/settings-and-roles.md](../../knowledge/settings-and-roles.md) (new file; from R8 to R10)
- [dev/knowledge/prototype.md](../../knowledge/prototype.md) ("What carried over"; from R18)

## Guidelines Updated

- [dev/guidelines/testing.md](../../guidelines/testing.md) (new file; from R16)
- [dev/guidelines/changelog-and-ci.md](../../guidelines/changelog-and-ci.md) (new file; from R17 and `contracts/ci-and-changelog.md`)

## Not extracted

- `plan.md`, `tasks.md`, `quickstart.md`, `alignment-check.md`, `checklists/`, `critiques/`:
  planning and run files.
- `opsmill-implement-report.md`: run record. The open low review findings (1, 6, 7, 8 and 9)
  are not filed yet.
- `contracts/public-api.md` and R14: documented for users in the README.

## Archive

Spec directory moved to `dev/specs/001-runner-core/` as a historical record. This repository
keeps finished specs in `dev/specs/` rather than `specs/archive/`.
