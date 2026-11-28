# Spec-kit installation

How spec-kit was installed in this repository, so the setup can be reproduced or upgraded.

## Engine

- Specify CLI `1.4.5`, recorded as `speckit_version` in `.specify/init-options.json`.
- Installed with:

  ```bash
  specify init --here --force --non-interactive --integration claude --script sh --extension git
  specify integration install codex --integration-options="--skills"
  ```

- Claude Code is the default integration. Both integrations write skills to
  `.agents/skills/`, through the `.claude/skills` symlink for Claude Code.

## Extensions

| Extension | Version | Source |
|-----------|---------|--------|
| `git` | 1.0.9 | Bundled with the Specify CLI |
| `opsmill` | 1.5.1 | [opsmill/opsmill-speckit v1.5.1](https://github.com/opsmill/opsmill-speckit/releases/tag/v1.5.1) |
| `critique` | 1.0.0 | Copy of [arunt14/spec-kit-critique](https://github.com/arunt14/spec-kit-critique) at commit `907fa6b`, kept in `opsmill/opsmill-skills` under `opsmill-presales/extensions/speckit-deps/critique` |
| `checkpoint` | 1.0.0 | Copy of [aaronrsun/spec-kit-checkpoint](https://github.com/aaronrsun/spec-kit-checkpoint) at commit `e253974`, kept in `opsmill/opsmill-skills` under `opsmill-presales/extensions/speckit-deps/checkpoint` |

The `opsmill` workflows call the `speckit-critique-run` and `speckit-checkpoint-commit`
skills, which is why `critique` and `checkpoint` are installed.

```bash
specify extension add opsmill --from https://github.com/opsmill/opsmill-speckit/archive/refs/tags/v1.5.1.zip
specify extension add <opsmill-skills>/opsmill-presales/extensions/speckit-deps/critique --dev
specify extension add <opsmill-skills>/opsmill-presales/extensions/speckit-deps/checkpoint --dev
```
