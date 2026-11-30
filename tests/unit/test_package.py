"""The package's version, and the Ray setting it changes when it is imported (ADR 0002)."""

from __future__ import annotations

import os
import subprocess
import sys

import nornir_ray

UV_VARIABLE = "RAY_ENABLE_UV_RUN_RUNTIME_ENV"

#: Prints the variable after `import nornir_ray`, then whether Ray read it as enabled.
#: `ray_constants` is read here only to prove that Ray took the value; the package never reads it.
PROBE = (
    "import os, nornir_ray\n"
    "from ray._private import ray_constants\n"
    f"print(os.environ.get({UV_VARIABLE!r}), ray_constants.RAY_ENABLE_UV_RUN_RUNTIME_ENV)\n"
)


def _probe(value: str | None) -> str:
    env = {key: item for key, item in os.environ.items() if key != UV_VARIABLE}
    if value is not None:
        env[UV_VARIABLE] = value
    completed = subprocess.run(
        [sys.executable, "-c", PROBE], env=env, capture_output=True, text=True, check=True, timeout=60
    )
    return completed.stdout.strip()


def test_package_exposes_version() -> None:
    assert nornir_ray.__version__


def test_import_turns_off_the_uv_runtime_env_before_ray_reads_it() -> None:
    assert _probe(None) == "0 False"


def test_import_keeps_a_value_the_user_set() -> None:
    assert _probe("1") == "1 True"
