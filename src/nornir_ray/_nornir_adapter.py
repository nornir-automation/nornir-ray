"""The only module that touches private Nornir code (constitution II).

Every private name used here is listed in `dev/knowledge/nornir-private-api.md` with what it
is for. `tests/unit/test_private_api_boundary.py` checks both rules.
"""

from __future__ import annotations

import copy
import functools
import hashlib
from collections.abc import Callable
from typing import Any, Protocol

from nornir.core.inventory import Host
from nornir.core.task import MultiResult, PartialResult, Result, Task
from ray import cloudpickle

from nornir_ray.settings import HostSettings
from nornir_ray.wire import TaskCall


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

    `inner` is the user's task. Nornir's runners call `_resolve_call` before the host begins;
    `RemoteTask` then builds the `TaskCall` for the host and puts the relay in place of the task
    function. The relay is wrapped with `functools.wraps(inner.task)`, and `params` is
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
        call = TaskCall(
            host=detach_host(host),
            fingerprint=host_fingerprint(host),
            site=HostSettings.from_host(host, self.dispatcher.site_key).site,
            fn=self.inner.task,
            params=self.inner.params,
            operation=None,
            asynchronous=asynchronous,
            name=self.name,
            severity_level=self.severity_level,
            global_dry_run=self.global_dry_run,
            config=self.nornir.config,
        )
        self.task = functools.wraps(self.inner.task)(self.dispatcher.relay(call))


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
