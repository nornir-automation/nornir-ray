"""Nornir runner plugin that runs tasks on a Ray cluster."""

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
