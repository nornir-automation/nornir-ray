# nornir-ray

A [Nornir](https://github.com/nornir-automation/nornir) runner plugin that runs tasks on a
[Ray](https://www.ray.io/) cluster.

This project is in early development. The requirements and design are being written as
specifications under `specs/` before any runner code lands. It targets Nornir 3.7
(currently `3.7.0b1`), which adds the runner capabilities this plugin depends on.

## Development

```bash
uv sync
uv run pytest
uv run ruff check && uv run ruff format --check
uv run ty check
```

See `AGENTS.md` for the repository layout and the specification workflow.

## License

Apache-2.0. See `LICENSE`.
