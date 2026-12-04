"""Errors raised by the Ray runner (research R14).

Every error names what failed, and pickles with its constructor arguments so it can travel
between the driver and the workers.
"""

from __future__ import annotations

from typing import Any

#: Reason given to `RayClusterUnreachableError` when the local machine is not a node of the
#: cluster (spec story 4, scenario 6; FR-010).
NOT_A_NODE_REASON = (
    "this machine is not a node of the cluster; in roles 'server' and 'worker' the machine that runs "
    "the runner must be a node of the cluster (join it with `ray start --address=<address>`)"
)


class NornirRayError(Exception):
    """Base class of every error raised by `nornir_ray`."""

    def _arguments(self) -> tuple[Any, ...]:
        raise NotImplementedError

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), self._arguments())


class TaskNotSerializableError(NornirRayError):
    """The task function or its arguments cannot be sent to the workers (FR-020)."""

    def __init__(self, task_name: str, reason: str) -> None:
        self.task_name = task_name
        self.reason = reason
        super().__init__(f"Task {task_name!r} cannot be sent to the Ray workers: {reason}")

    def _arguments(self) -> tuple[Any, ...]:
        return (self.task_name, self.reason)


class RayClusterUnreachableError(NornirRayError):
    """Roles `server` and `worker` cannot connect to the Ray cluster (FR-010)."""

    def __init__(self, address: str, reason: str) -> None:
        self.address = address
        self.reason = reason
        super().__init__(f"Cannot use the Ray cluster at {address}: {reason}")

    def _arguments(self) -> tuple[Any, ...]:
        return (self.address, self.reason)


class WorkerDiedError(NornirRayError):
    """The worker serving a host died during its call (FR-017)."""

    def __init__(self, host: str, node: str, worker_id: str, reason: str) -> None:
        self.host = host
        self.node = node
        self.worker_id = worker_id
        self.reason = reason
        super().__init__(f"The Ray worker {worker_id} on node {node} died while running host {host!r}: {reason}")

    def _arguments(self) -> tuple[Any, ...]:
        return (self.host, self.node, self.worker_id, self.reason)


class RemoteTaskError(NornirRayError):
    """A task's exception could not be rebuilt on the driver (FR-021)."""

    def __init__(self, type_name: str, message: str, host: str) -> None:
        self.type_name = type_name
        self.message = message
        self.host = host
        super().__init__(f"Task on host {host!r} raised {type_name}: {message}")

    def _arguments(self) -> tuple[Any, ...]:
        return (self.type_name, self.message, self.host)


class OperationTaskNotOnWorkerError(NornirRayError):
    """The worker has no registration for the Operation task selected on the driver."""

    def __init__(self, operation: str, platform: str, connection: str, host: str) -> None:
        self.operation = operation
        self.platform = platform
        self.connection = connection
        self.host = host
        super().__init__(
            f"The Ray worker running host {host!r} has no task for Operation {operation!r} "
            f"(platform {platform!r}, connection {connection!r}); register it through an entry point "
            "in a package installed on the workers"
        )

    def _arguments(self) -> tuple[Any, ...]:
        return (self.operation, self.platform, self.connection, self.host)


class NoWorkerNodeError(NornirRayError):
    """No live node can run workers for the role."""

    def __init__(self, role: str, address: str | None) -> None:
        self.role = role
        self.address = address
        where = "the local Ray" if address is None else f"the Ray cluster at {address}"
        super().__init__(f"No live node of {where} can run workers in role {role!r}")

    def _arguments(self) -> tuple[Any, ...]:
        return (self.role, self.address)


class RunnerSettingsError(NornirRayError, ValueError):
    """A runner setting is invalid, unknown or missing."""

    def __init__(self, field: str, value: Any, source: str, reason: str = "invalid value") -> None:
        self.field = field
        self.value = value
        self.source = source
        self.reason = reason
        super().__init__(f"Runner setting {field!r} = {value!r} (from {source}): {reason}")

    def _arguments(self) -> tuple[Any, ...]:
        return (self.field, self.value, self.source, self.reason)
