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

## OpsMill workflow bundle

The OpsMill commands, workflows and their third-party dependencies come from the
[`opsmill-sdd` bundle](https://github.com/opsmill/opsmill-speckit/tree/main/bundles/opsmill-sdd)
of [opsmill/opsmill-speckit](https://github.com/opsmill/opsmill-speckit), which pins every
component at an exact version. `.specify/bundle-records.json` records what it installed.

```bash
for kind in extension preset workflow bundle; do
  curl -fsSL -o ".specify/$kind-catalogs.yml" \
    "https://raw.githubusercontent.com/opsmill/opsmill-speckit/main/catalog/specify/$kind-catalogs.yml"
done
specify bundle install opsmill-sdd
```

| Component | Kind | Version |
|-----------|------|---------|
| `opsmill` | extension | 1.5.1 |
| `critique` | extension | 1.0.0 |
| `checkpoint` | extension | 1.0.0 |
| `reconcile` | extension | 1.3.1 |
| `critique-opsmill` | preset | 1.5.0 |
| `reconcile-opsmill` | preset | 1.5.0 |
| `opsmill-prep`, `opsmill-implement`, `opsmill-auto` | workflows | see `.specify/workflows/` |

The `git` extension (1.0.9) is bundled with the Specify CLI and installed separately with
`specify init --extension git`.

`.specify/workflows/runs/` is gitignored: it holds the state of each workflow run, with
absolute paths of the machine, and the workflows refuse to run when it is not ignored.

To move to a later release: `specify bundle update opsmill-sdd`.
