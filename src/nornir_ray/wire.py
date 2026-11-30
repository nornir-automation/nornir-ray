"""What the driver sends to a worker for one host, and what the worker streams back.

Types follow data-model.md "TaskCall and OperationCall" and "Wire events". Exceptions raised
on a worker cross the process boundary in a portable form (research R11):

1. as is, when the exception pickles and unpickles;
2. otherwise as an `ExceptionPayload`, rebuilt on the driver without calling the constructor
   (needed for Nornir exceptions whose constructor takes other arguments than the message);
3. otherwise as `RemoteTaskError(type_name, message, host)`.

`NornirSubTaskError` holds the worker's subtask and its results, which cannot travel. It
travels as a `SubtaskErrorPayload` (the subtask's name, number and results) and is rebuilt on
the driver around a `SubtaskName`; the relay then puts the driver's stand-in subtask in its place.

Subtask numbers: the worker numbers each subtask of a call when it starts, and stores the
number on the subtask in the attribute `SUBTASK_ID_ATTRIBUTE`. Subtask events carry the number,
so the driver matches them to the right stand-in also when subtasks run at the same time or
share a name.
"""

from __future__ import annotations

import importlib
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from nornir.core.configuration import Config
from nornir.core.exceptions import NornirSubTaskError
from nornir.core.inventory import Host
from nornir.core.task import MultiResult, Result
from ray import cloudpickle

from nornir_ray.errors import RemoteTaskError
from nornir_ray.results import RunLocation


@dataclass(frozen=True)
class OperationCall:
    """The Operation part of a call: the task and input selected on the driver for one host.

    `task_qualname` is `task_qualname(task)` of the task selected on the driver; the worker
    compares it with the task it finds in its own `OperationRegistry`.
    """

    operation: str
    platform: str
    connection: str
    task_qualname: str
    input: Any


def task_qualname(task: Callable[..., Any]) -> str:
    """Return `"<module>.<qualified name>"` of a task function, to compare tasks across processes."""
    module = getattr(task, "__module__", None) or "<unknown>"
    qualname = getattr(task, "__qualname__", None) or type(task).__qualname__
    return f"{module}.{qualname}"


#: The attribute in which the worker stores a subtask's number on the worker-side subtask.
SUBTASK_ID_ATTRIBUTE = "_nornir_ray_subtask_id"


def subtask_id(task: Any) -> int | None:
    """Return the number the worker gave the subtask `task`, or `None` for the top task."""
    return getattr(task, SUBTASK_ID_ATTRIBUTE, None)


def _new_call_id() -> str:
    return uuid.uuid4().hex


@dataclass(frozen=True, kw_only=True)
class TaskCall:
    """One host's call, sent from the driver to the worker that serves the host.

    `replaces` is set when the host's last call changed `host.data` on the worker and the
    driver applied the same change: it is the fingerprint of that last call, and tells the
    worker that its kept host already matches `fingerprint`.
    """

    host: Host
    fingerprint: str
    site: str | None
    fn: Callable[..., Any] | None
    params: dict[str, Any]
    operation: OperationCall | None
    asynchronous: bool
    name: str
    severity_level: int
    global_dry_run: bool
    config: Config
    call_id: str = field(default_factory=_new_call_id)
    replaces: str | None = None


# Portable exceptions


@dataclass(frozen=True)
class ExceptionPayload:
    """An exception that does not survive pickling, reduced to its type, `args` and attributes."""

    module: str
    qualname: str
    args: tuple[Any, ...]
    state: dict[str, Any]
    message: str
    host: str

    @property
    def type_name(self) -> str:
        return _qualified_name(self.module, self.qualname)


@dataclass(frozen=True)
class SubtaskErrorPayload:
    """A `NornirSubTaskError`: the name and number of the subtask that failed, and its results."""

    task_name: str
    results: list[WireEntry]
    subtask_id: int | None = None


class SubtaskName:
    """Stands for the failed subtask in a rebuilt `NornirSubTaskError` until the relay replaces it."""

    def __init__(self, name: str, subtask_id: int | None = None) -> None:
        self.name = name
        self.subtask_id = subtask_id

    def __repr__(self) -> str:
        return self.name


#: What an exception becomes on the wire.
PortableException = BaseException | ExceptionPayload | SubtaskErrorPayload


def _qualified_name(module: str, qualname: str) -> str:
    return qualname if module == "builtins" else f"{module}.{qualname}"


def _type_name(error: BaseException) -> str:
    return _qualified_name(type(error).__module__, type(error).__qualname__)


def _message(error: BaseException) -> str:
    try:
        return str(error)
    except Exception:  # a broken __str__ must not hide the original failure
        return repr(error.args)


def _survives_pickling(error: BaseException) -> bool:
    try:
        rebuilt = cloudpickle.loads(cloudpickle.dumps(error))
    except Exception:  # any failure means the exception cannot travel as is
        return False
    return type(rebuilt) is type(error)


def _payload(error: BaseException, host: str) -> ExceptionPayload | None:
    payload = ExceptionPayload(
        module=type(error).__module__,
        qualname=type(error).__qualname__,
        args=tuple(error.args),
        state=dict(getattr(error, "__dict__", {})),
        message=_message(error),
        host=host,
    )
    try:
        rebuilt = _rebuild(cloudpickle.loads(cloudpickle.dumps(payload)))
    except Exception:  # any failure means the payload cannot travel
        return None
    return payload if type(rebuilt) is type(error) else None


def _rebuild(payload: ExceptionPayload) -> BaseException:
    target: Any = importlib.import_module(payload.module)
    for part in payload.qualname.split("."):
        target = getattr(target, part)
    if not (isinstance(target, type) and issubclass(target, BaseException)):
        raise TypeError(f"{payload.type_name} is not an exception type")
    error = target.__new__(target)
    error.args = payload.args
    error.__dict__.update(payload.state)
    return error


def to_portable(error: BaseException | None, host: str) -> PortableException | None:
    """Return `error` in a form that can be sent from a worker to the driver for `host`."""
    if error is None:
        return None
    if isinstance(error, NornirSubTaskError):
        return SubtaskErrorPayload(str(error.task), wire_results(error.result, host), subtask_id(error.task))
    if _survives_pickling(error):
        return error
    payload = _payload(error, host)
    if payload is not None:
        return payload
    return RemoteTaskError(_type_name(error), _message(error), host)


def from_portable(portable: PortableException | None, host: Host | None = None) -> BaseException | None:
    """Return the exception that `to_portable` sent; `RemoteTaskError` when it cannot be rebuilt.

    `host` is set on the results of a rebuilt `NornirSubTaskError`.
    """
    if isinstance(portable, SubtaskErrorPayload):
        results = rebuild_results(portable.results, host, portable.task_name)
        return NornirSubTaskError(task=SubtaskName(portable.task_name, portable.subtask_id), result=results)
    if not isinstance(portable, ExceptionPayload):
        return portable
    try:
        return _rebuild(portable)
    except Exception:  # the type may be missing on the driver
        return RemoteTaskError(portable.type_name, portable.message, portable.host)


# Results and events


#: `Result` attributes that `WireResult` carries in its own fields; any other attribute is extra.
_RESULT_FIELDS = frozenset(
    {"name", "result", "host", "changed", "diff", "failed", "exception", "severity_level", "stdout", "stderr"}
)


@dataclass(frozen=True)
class WireResult:
    """A Nornir `Result` without its host, with its exception in portable form.

    `extra` holds the attributes a task set on the result through `Result(**kwargs)` or
    afterwards, such as `Result(host, result=..., session_id=3)`.
    """

    name: str | None
    result: Any
    changed: bool
    diff: str
    failed: bool
    exception: PortableException | None
    severity_level: int
    stdout: str | None = None
    stderr: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_result(cls, result: Result, host: str) -> WireResult:
        return cls(
            name=result.name,
            result=result.result,
            changed=result.changed,
            diff=result.diff,
            failed=result.failed,
            exception=to_portable(result.exception, host),
            severity_level=result.severity_level,
            stdout=result.stdout,
            stderr=result.stderr,
            extra={key: value for key, value in vars(result).items() if key not in _RESULT_FIELDS},
        )

    def to_result(self, host: Host | None) -> Result:
        result: Result = Result(
            host=host,
            result=self.result,
            changed=self.changed,
            diff=self.diff,
            failed=self.failed,
            exception=from_portable(self.exception, host),
            severity_level=self.severity_level,
            **self.extra,
        )
        result.name = self.name
        result.stdout = self.stdout
        result.stderr = self.stderr
        return result


@dataclass(frozen=True)
class WireMultiResult:
    """A `MultiResult` nested in another one: the results of a subtask that ran subtasks."""

    name: str
    results: list[WireEntry]


#: One entry of a host's results: a result, or the nested results of a subtask.
WireEntry = WireResult | WireMultiResult


def wire_results(results: MultiResult, host: str) -> list[WireEntry]:
    """Return `results` in wire form, keeping nested `MultiResult`s nested."""
    return [
        WireMultiResult(item.name, wire_results(item, host))
        if isinstance(item, MultiResult)
        else WireResult.from_result(item, host)
        for item in results
    ]


def rebuild_results(entries: list[WireEntry], host: Host | None, name: str) -> MultiResult:
    """Return the `MultiResult` named `name` that `wire_results` sent, with `host` on each result."""
    results = MultiResult(name)
    for entry in entries:
        if isinstance(entry, WireMultiResult):
            results.append(rebuild_results(entry.results, host, entry.name))  # ty: ignore[invalid-argument-type]
        else:
            results.append(entry.to_result(host))
    return results


@dataclass(frozen=True)
class WirePartial:
    """A partial result reported by the task or a subtask; the driver yields it as a `PartialResult`.

    `name` is the name of the task or subtask that reported it; `subtask` is the number of the
    subtask that reported it, or `None` when the top task reported it.
    """

    result: Any
    progress: Any
    name: str | None = None
    subtask: int | None = None


@dataclass(frozen=True)
class WireSubtaskStarted:
    """A subtask started on the worker; the driver calls `subtask_instance_started`.

    `parent` is the number of the subtask that runs it, or `None` when the top task runs it.
    """

    name: str
    severity_level: int
    params: dict[str, Any]
    subtask: int
    parent: int | None = None


@dataclass(frozen=True)
class WireSubtaskCompleted:
    """A subtask completed on the worker; the driver calls `subtask_instance_completed`."""

    name: str
    results: list[WireEntry]
    subtask: int


@dataclass(frozen=True)
class WireFinal:
    """The last event of a call: the top result followed by the subtask results, and where it ran.

    `data` is the host's `data` after the task, when the task changed it; the driver applies it
    to its own host, as `ThreadedRunner` leaves the task's change in the inventory.
    """

    results: list[WireEntry]
    location: RunLocation
    data: dict[str, Any] | None = None


#: Any event a worker streams back for one call.
WireEvent = WirePartial | WireSubtaskStarted | WireSubtaskCompleted | WireFinal
