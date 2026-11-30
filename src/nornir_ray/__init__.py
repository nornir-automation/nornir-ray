"""Nornir runner plugin that runs tasks on a Ray cluster."""

import os

# Ray reads this variable once, when `ray` is first imported, so it is set here, before any
# module of the package imports Ray (ADR 0002). With `0`, Ray workers started under `uv run`
# use the driver's environment instead of building a uv environment each, and Ray does not
# copy the project, with its `.venv`, into every session folder. A value the user set is kept.
# It has no effect when Ray was imported before `nornir_ray`.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")

from importlib.metadata import version

from nornir_ray.errors import (
    NornirRayError,
    NoWorkerNodeError,
    OperationTaskNotOnWorkerError,
    RayClusterUnreachableError,
    RemoteTaskError,
    RunnerSettingsError,
    TaskNotSerializableError,
    WorkerDiedError,
)
from nornir_ray.results import RunLocation
from nornir_ray.runner import RayRunner

__version__ = version("nornir-ray")

__all__ = [
    "NoWorkerNodeError",
    "NornirRayError",
    "OperationTaskNotOnWorkerError",
    "RayClusterUnreachableError",
    "RayRunner",
    "RemoteTaskError",
    "RunLocation",
    "RunnerSettingsError",
    "TaskNotSerializableError",
    "WorkerDiedError",
    "__version__",
]
