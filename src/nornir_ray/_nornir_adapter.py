"""The only module that touches private Nornir code (constitution II).

Every private name used here is listed in `dev/knowledge/nornir-private-api.md` with what it
is for. `tests/unit/test_private_api_boundary.py` checks both rules.
"""

from __future__ import annotations

import copy
import functools
import hashlib
import inspect
from collections.abc import Callable
from typing import Any, Protocol

from nornir.core.inventory import Host
from nornir.core.operations import _OperationTask
from nornir.core.task import MultiResult, PartialResult, Result, Task
from ray import cloudpickle

from nornir_ray.errors import TaskNotSerializableError
from nornir_ray.results import RAY_ATTRIBUTE
from nornir_ray.settings import HostSettings
from nornir_ray.wire import OperationCall, TaskCall, task_qualname


def detach_host(host: Host) -> Host:
    """Return a copy of `host` without its sessions, to send to a worker (research R5).

    The copy shares the inventory data (attributes, groups, defaults, data, connection
    options) with `host`; only the session state is new and empty. `host` keeps its sessions.
    Nornir 3.7 has no public way to copy a host without its sessions, so the private session
    caches are replaced here.
    """
    detached = copy.copy(host)
    detached.connections = {}
    detached._async_connections = {}
    detached._capability_connections = {}
    detached._opening = {}
    return detached


def host_fingerprint(host: Host) -> str:
    """Return the `blake2b` hex digest of the cloudpickled detached `host`.

    Two hosts with the same inventory data have the same fingerprint, whatever sessions they
    hold. A worker compares it with the fingerprint of the host it keeps, to know when to close
    the old sessions (data-model.md `HostSlot.fingerprint`).
    """
    return hashlib.blake2b(cloudpickle.dumps(detach_host(host))).hexdigest()


def built_from_configuration() -> bool:
    """Return whether Nornir is building the runner from `runner.options` of its configuration.

    Call it from `RayRunner.__init__` only. `InitNornir` builds the runner in
    `nornir.init_nornir.load_runner`, as `runner_plugin(**config.runner.options)`, so the
    options then come from the configuration, not from code. Nornir 3.7 passes no sign of
    this to the runner, so the caller of `__init__` is checked by its function and module name.
    """
    frame = inspect.currentframe()
    try:
        init = frame.f_back if frame is not None else None
        caller = init.f_back if init is not None else None
        return (
            caller is not None
            and caller.f_code.co_name == "load_runner"
            and caller.f_globals.get("__name__") == "nornir.init_nornir"
        )
    finally:
        del frame


# Serialization checks (research R11)


def _check_serializable(task_name: str, value: Any) -> None:
    """Raise `TaskNotSerializableError` when `value` cannot be serialized with `ray.cloudpickle`."""
    try:
        cloudpickle.dumps(value)
    except Exception as error:  # any failure means the value cannot reach the workers
        raise TaskNotSerializableError(task_name, f"{type(error).__name__}: {error}") from error


def check_sendable(task: Task) -> None:
    """Raise `TaskNotSerializableError` when `task` cannot be sent to the workers (FR-020).

    For a plain task, the task function and its parameters are serialized. For an Operation,
    the input shared by all hosts is serialized; an input built for each host is checked when
    the host starts (`RemoteTask`), so only that host fails.
    """
    if isinstance(task, _OperationTask):
        if not task.per_host:
            _check_serializable(task.name, task.params_source)
        return
    _check_serializable(task.name, (task.task, task.params))


# The driver-side stand-in task (research R2)


class Dispatcher(Protocol):
    """What `RemoteTask` needs from the runner to send one host's call to its worker."""

    @property
    def site_key(self) -> str | None:
        """The inventory data key that holds a host's site, or `None` for `ray.site`."""
        ...

    def relay(self, call: TaskCall) -> Callable[..., Any]:
        """Return the function that runs in place of the task: it sends `call` and relays the events."""
        ...


class RemoteTask(Task):
    """Stands in for the user's task on the driver: Nornir runs it, it runs the task on a worker.

    `inner` is the user's task. Nornir's runners call `_resolve_call` (sync) or `_aresolve_call`
    (async) before the host begins; `RemoteTask` calls the same method on `inner`, so an
    Operation selects its task and builds its input on the driver, then builds the `TaskCall`
    for the host and puts the relay in place of the task function. `_check_result` runs the
    output check of `inner` on the driver. The relay is wrapped with `functools.wraps(inner.task)`, and `params` is
    `inner.params`, so processors see the user's task name and parameters.
    """

    def __init__(self, inner: Task, dispatcher: Dispatcher) -> None:
        super().__init__(
            inner.task,
            inner.nornir,
            inner.global_dry_run,
            inner.processors,
            name=inner.name,
            severity_level=inner.severity_level,
            parent_task=inner.parent_task,
        )
        self.inner = inner
        self.params = inner.params
        self.dispatcher = dispatcher

    def copy(self) -> RemoteTask:
        return RemoteTask(self.inner.copy(), self.dispatcher)

    def _resolve_call(self, host: Host, asynchronous: bool) -> None:
        self.inner._resolve_call(host, asynchronous)
        self._prepare_call(host, asynchronous)

    async def _aresolve_call(self, host: Host) -> None:
        await self.inner._aresolve_call(host)
        self._prepare_call(host, asynchronous=True)

    def _check_result(self, result: Result) -> Result:
        """Run the output check of `inner` on the driver; an Operation checks its output model here.

        When the check replaces the result, the new result keeps the `ray` attribute (FR-023).
        """
        self.inner.host = self.host
        checked = self.inner._check_result(result)
        location = getattr(result, RAY_ATTRIBUTE, None)
        if checked is not result and location is not None:
            setattr(checked, RAY_ATTRIBUTE, location)
        return checked

    def _prepare_call(self, host: Host, asynchronous: bool) -> None:
        """Build the host's call from `inner`, once `inner` selected its task and input, and put the relay in place."""
        self.params = self.inner.params
        operation = _operation_call(self.inner, host)
        if operation is not None and isinstance(self.inner, _OperationTask) and self.inner.per_host:
            _check_serializable(self.name, operation.input)
        call = TaskCall(
            host=detach_host(host),
            fingerprint=host_fingerprint(host),
            site=HostSettings.from_host(host, self.dispatcher.site_key).site,
            fn=self.inner.task if operation is None else None,
            params=self.inner.params if operation is None else {},
            operation=operation,
            asynchronous=asynchronous,
            name=self.name,
            severity_level=self.severity_level,
            global_dry_run=self.global_dry_run,
            config=self.nornir.config,
        )
        self.task = functools.wraps(self.inner.task)(self.dispatcher.relay(call))


def _operation_call(task: Task, host: Host) -> OperationCall | None:
    """Return the Operation part of the call when `task` is an Operation, after it selected its task and input."""
    if not isinstance(task, _OperationTask):
        return None
    platform = host.get_connection_parameters(task.connection).platform
    if platform is None:  # selection already failed for a host without a platform
        msg = f"host {host.name!r} has no platform for connection {task.connection!r}"
        raise ValueError(msg)
    return OperationCall(
        operation=task.operation.name,
        platform=platform,
        connection=task.connection,
        task_qualname=task_qualname(task.task),
        input=task.params["params"],
    )


def _stand_in(task: Task) -> Result:
    msg = "a stand-in subtask is never run on the driver"
    raise RuntimeError(msg)


def start_stand_in_subtask(parent: Task, host: Host, name: str, severity_level: int, params: dict[str, Any]) -> Task:
    """Return a stand-in for a subtask that started on the worker, and fire `subtask_instance_started`.

    The stand-in has the subtask's name, severity level and parameters, `parent` as its parent
    and the host's run state, as a subtask created by `Task.run` has (research R12).
    """
    subtask = parent._create_subtask(_stand_in, {"name": name, "severity_level": severity_level})
    subtask.params = params
    subtask.host = host
    subtask.processors.subtask_instance_started(subtask, host)
    return subtask


def report_subtask_partial(subtask: Task, partial: PartialResult) -> None:
    """Report a partial result of a subtask that runs on the worker, as `Task.run` would."""
    subtask._report(partial)


def complete_stand_in_subtask(subtask: Task, results: MultiResult) -> None:
    """Fire `subtask_instance_completed` for a stand-in, unless the host is already recorded."""
    subtask.results = results
    state = subtask._host_state
    if state is None or not state.is_recorded():
        subtask.processors.subtask_instance_completed(subtask, subtask.host, results)
