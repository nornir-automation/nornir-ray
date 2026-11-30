"""Session fixtures: the simulated plugins' entry points, one local Ray, and a subprocess helper.

Research R16: tests that involve Ray run on one real local Ray started for the whole test
session. Its workers get `PYTHONPATH` set to the tests directory and the entry-point directory,
so they import `sim.*` and find the simulated plugins exactly as the driver does.

Unit tests do not request `ray_session`, so they never start Ray.

Ray keeps a session folder of logs and sockets for every Ray it starts, a few hundred MB each,
and never removes it. `ray_temp_dir` points `RAY_TMPDIR` at one new folder for the test
session, so the session Ray and the Ray clusters that test subprocesses start write there, and
removes that folder at the end.
"""

from __future__ import annotations

import os

# Ray reads this setting once, when it is imported, so it must be set before `import ray`.
# Under `uv run`, Ray would otherwise copy the project, with its `.venv`, into the session
# folder of every Ray it starts, and build a uv environment for each worker (ADR 0002).
# `nornir_ray` sets it too, but this module imports Ray first.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")

import importlib
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import ray
from sim import counter
from sim.entry_points import write_entry_points

TESTS_DIR = Path(__file__).resolve().parent
RAY_NAMESPACE = "nornir-ray-tests"

RunScript = Callable[..., subprocess.CompletedProcess[str]]


def _python_path(entry_points_dir: Path) -> str:
    parts = [str(TESTS_DIR), str(entry_points_dir)]
    existing = os.environ.get("PYTHONPATH")
    if existing:
        parts.append(existing)
    return os.pathsep.join(parts)


@pytest.fixture(scope="session", autouse=True)
def sim_entry_points(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """Write the simulated plugins' `dist-info` and put its directory on `sys.path`."""
    directory = write_entry_points(tmp_path_factory.mktemp("entry_points"))
    sys.path.append(str(directory))
    importlib.invalidate_caches()
    yield directory
    sys.path.remove(str(directory))


@pytest.fixture(scope="session")
def sim_python_path(sim_entry_points: Path) -> str:
    """The `PYTHONPATH` that Ray workers and subprocesses use: tests dir, then entry points."""
    return _python_path(sim_entry_points)


@pytest.fixture(scope="session", autouse=True)
def ray_temp_dir() -> Iterator[Path]:
    """Give Ray a temporary folder for the test session (`RAY_TMPDIR`), and remove it at the end.

    The folder is short and directly under the system temporary folder: Ray puts Unix socket
    paths in it, and those are limited to about 100 characters.
    """
    directory = Path(tempfile.mkdtemp(prefix="nr-ray-"))
    previous = os.environ.get("RAY_TMPDIR")
    os.environ["RAY_TMPDIR"] = str(directory)
    try:
        yield directory
    finally:
        if previous is None:
            os.environ.pop("RAY_TMPDIR", None)
        else:
            os.environ["RAY_TMPDIR"] = previous
        shutil.rmtree(directory, ignore_errors=True)


@pytest.fixture(scope="session")
def ray_session(sim_python_path: str, ray_temp_dir: Path) -> Iterator[None]:
    """Start one local Ray for the test session and stop it at the end."""
    if ray.is_initialized():
        pytest.fail("Ray is already initialized; the test session must start its own local Ray")
    ray.init(
        address="local",
        namespace=RAY_NAMESPACE,
        include_dashboard=False,
        runtime_env={"env_vars": {"PYTHONPATH": sim_python_path}},
    )
    try:
        yield
    finally:
        ray.shutdown()


@pytest.fixture
def session_counter(ray_session: None) -> Iterator[None]:
    """Reset `SessionCounter` so the test starts from zero, and again when it ends."""
    counter.reset()
    yield
    counter.reset()


@pytest.fixture(scope="session")
def run_script(sim_python_path: str) -> RunScript:
    """Return a helper that runs Python source in a subprocess with the session's `PYTHONPATH`.

    The helper takes the script text, an optional `timeout` in seconds (default 120) and an
    optional `env` dict of extra variables, and returns the `CompletedProcess` with text output.
    """

    def run(
        script: str, *, timeout: float = 120, env: dict[str, str] | None = None
    ) -> subprocess.CompletedProcess[str]:
        environment = {
            **os.environ,
            "PYTHONPATH": sim_python_path,
            "RAY_ENABLE_UV_RUN_RUNTIME_ENV": "0",
            **(env or {}),
        }
        return subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=environment,
            check=False,
        )

    return run
