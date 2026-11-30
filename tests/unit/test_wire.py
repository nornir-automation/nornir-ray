"""Wire types sent between the driver and the workers (data-model.md `TaskCall`, wire events; research R11)."""

from __future__ import annotations

import logging
import threading
from typing import Any, cast

import pytest
from nornir.core.configuration import Config
from nornir.core.exceptions import ConnectionModeMismatchError, NornirSubTaskError
from nornir.core.inventory import Host
from nornir.core.task import MultiResult, Result
from ray import cloudpickle

from nornir_ray import RemoteTaskError, RunLocation
from nornir_ray.wire import (
    ExceptionPayload,
    OperationCall,
    SubtaskErrorPayload,
    SubtaskName,
    TaskCall,
    WireFinal,
    WireMultiResult,
    WirePartial,
    WireResult,
    WireSubtaskCompleted,
    WireSubtaskStarted,
    from_portable,
    rebuild_results,
    to_portable,
    wire_results,
)


def _round_trip(value: Any) -> Any:
    return cloudpickle.loads(cloudpickle.dumps(value))


def _sample_task(task: Any, word: str) -> str:
    return word


def _task_call(**overrides: Any) -> TaskCall:
    fields: dict[str, Any] = {
        "host": Host(name="r1", hostname="10.0.0.1", platform="ios"),
        "fingerprint": "abc",
        "site": "paris",
        "fn": _sample_task,
        "params": {"word": "hello"},
        "operation": None,
        "asynchronous": False,
        "name": "_sample_task",
        "severity_level": logging.INFO,
        "global_dry_run": False,
        "config": Config(),
    }
    fields.update(overrides)
    return TaskCall(**fields)


class LockedError(Exception):
    """An exception holding a lock: it cannot be pickled at all."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.lock = threading.Lock()


# TaskCall and OperationCall


def test_task_call_gets_a_uuid4_hex_call_id() -> None:
    first = _task_call()
    second = _task_call()
    assert len(first.call_id) == 32
    int(first.call_id, 16)
    assert first.call_id != second.call_id


def test_task_call_round_trip() -> None:
    call = _task_call()
    copy = _round_trip(call)
    assert copy.call_id == call.call_id
    assert copy.host.name == "r1"
    assert copy.host.hostname == "10.0.0.1"
    assert copy.fingerprint == "abc"
    assert copy.site == "paris"
    assert copy.fn is _sample_task
    assert copy.params == {"word": "hello"}
    assert copy.operation is None
    assert copy.asynchronous is False
    assert copy.name == "_sample_task"
    assert copy.severity_level == logging.INFO
    assert copy.global_dry_run is False
    assert isinstance(copy.config, Config)


def test_operation_call_round_trip_inside_a_task_call() -> None:
    operation = OperationCall(
        operation="get_facts", platform="ios", connection="sim", task_qualname="pkg.get_facts", input={"a": 1}
    )
    call = _task_call(fn=None, params={}, operation=operation)
    copy = _round_trip(call)
    assert copy.fn is None
    assert copy.operation == operation


# Wire events


def test_wire_events_round_trip() -> None:
    result = WireResult(
        name="t", result={"k": 1}, changed=True, diff="+a", failed=False, exception=None, severity_level=logging.INFO
    )
    location = RunLocation(node_id="n1", node_name="node-1", site=None, worker_id="n1/0")
    events = [
        WirePartial(result={"step": 1}, progress=0.5),
        WireSubtaskStarted(name="sub", severity_level=logging.DEBUG, params={"x": 1}, subtask=1),
        WireSubtaskCompleted(name="sub", results=[result], subtask=1),
        WireFinal(results=[result], location=location),
    ]
    for event in events:
        assert _round_trip(event) == event


# Exception portability


def test_picklable_exception_travels_as_is() -> None:
    error = ValueError("boom")
    portable = to_portable(error, "r1")
    assert portable is error
    rebuilt = from_portable(_round_trip(portable))
    assert type(rebuilt) is ValueError
    assert str(rebuilt) == "boom"


def test_nornir_exception_with_other_constructor_arguments_is_rebuilt_from_its_payload() -> None:
    error = ConnectionModeMismatchError("sim", "sync", "asyncio")
    with pytest.raises(TypeError):
        _round_trip(error)
    portable = to_portable(error, "r1")
    assert isinstance(portable, ExceptionPayload)
    rebuilt = from_portable(_round_trip(portable))
    assert type(rebuilt) is ConnectionModeMismatchError
    assert str(rebuilt) == str(error)
    assert rebuilt.args == error.args
    assert rebuilt.connection_name == "sim"


def test_exception_that_cannot_be_rebuilt_becomes_remote_task_error() -> None:
    error = LockedError("held a lock")
    portable = to_portable(error, "r1")
    assert isinstance(portable, RemoteTaskError)
    rebuilt = from_portable(_round_trip(portable))
    assert isinstance(rebuilt, RemoteTaskError)
    assert rebuilt.type_name == f"{LockedError.__module__}.LockedError"
    assert rebuilt.message == "held a lock"
    assert rebuilt.host == "r1"


def test_payload_whose_type_cannot_be_imported_becomes_remote_task_error() -> None:
    payload = ExceptionPayload(
        module="no_such_module_xyz", qualname="Gone", args=("lost",), state={}, message="lost", host="r1"
    )
    rebuilt = from_portable(payload)
    assert isinstance(rebuilt, RemoteTaskError)
    assert rebuilt.type_name == "no_such_module_xyz.Gone"
    assert rebuilt.message == "lost"
    assert rebuilt.host == "r1"


def test_none_stays_none() -> None:
    assert to_portable(None, "r1") is None
    assert from_portable(None) is None


# WireResult


def test_wire_result_round_trip_into_a_nornir_result() -> None:
    host = Host(name="r1")
    original = Result(host=host, result="out", changed=True, diff="+x", failed=False, severity_level=logging.WARNING)
    original.name = "my_task"
    wire = _round_trip(WireResult.from_result(original, "r1"))
    rebuilt = wire.to_result(host)
    assert isinstance(rebuilt, Result)
    assert rebuilt.host is host
    assert rebuilt.name == "my_task"
    assert rebuilt.result == "out"
    assert rebuilt.changed is True
    assert rebuilt.diff == "+x"
    assert rebuilt.failed is False
    assert rebuilt.exception is None
    assert rebuilt.severity_level == logging.WARNING


def test_failed_wire_result_carries_a_portable_exception() -> None:
    host = Host(name="r1")
    original = Result(host=host, result="Traceback ...", failed=True, exception=LockedError("held a lock"))
    original.name = "my_task"
    wire = _round_trip(WireResult.from_result(original, "r1"))
    rebuilt = wire.to_result(host)
    assert rebuilt.failed is True
    assert isinstance(rebuilt.exception, RemoteTaskError)
    assert rebuilt.exception.host == "r1"


def test_wire_result_keeps_stdout_stderr_and_extra_attributes() -> None:
    host = Host(name="r1")
    original = Result(host=host, result="out", extra="x", count=3)
    original.name = "my_task"
    original.stdout = "printed"
    original.stderr = "warned"
    rebuilt = _round_trip(WireResult.from_result(original, "r1")).to_result(host)
    assert rebuilt.stdout == "printed"
    assert rebuilt.stderr == "warned"
    assert rebuilt.extra == "x"
    assert rebuilt.count == 3


def test_wire_partial_keeps_the_name_of_the_task_that_reported_it() -> None:
    partial = WirePartial(result="step", progress=None, name="sub")
    assert _round_trip(partial).name == "sub"
    assert WirePartial(result="step", progress=None).name is None


def _multi(name: str, *results: Result | MultiResult) -> MultiResult:
    multi = MultiResult(name)
    multi.extend(cast("tuple[Result, ...]", results))
    return multi


def _named(host: Host, name: str, value: Any) -> Result:
    result = Result(host=host, result=value)
    result.name = name
    return result


def test_results_with_a_nested_multi_result_round_trip() -> None:
    host = Host(name="r1")
    inner = _multi("inner", _named(host, "inner", "in"), _named(host, "sub-0", 0), _named(host, "sub-1", 1))
    outer = _multi("outer", _named(host, "outer", "out"), inner, _named(host, "last", "l"))

    entries = _round_trip(wire_results(outer, "r1"))
    assert isinstance(entries[1], WireMultiResult)
    rebuilt = rebuild_results(entries, host, "outer")

    assert isinstance(rebuilt, MultiResult)
    assert rebuilt.name == "outer"
    assert [type(item) for item in rebuilt] == [Result, MultiResult, Result]
    nested = cast("MultiResult", rebuilt[1])
    assert [item.result for item in nested] == ["in", 0, 1]
    assert nested.name == "inner"
    assert all(result.host is host for result in (rebuilt[0], rebuilt[2], *nested))


def test_subtask_error_travels_as_the_subtask_name_and_its_results() -> None:
    worker_host = Host(name="r1")
    failed = Result(worker_host, result="boom", failed=True, exception=ValueError("boom"))
    failed.name = "sub-fail"
    subtask_results = MultiResult("sub-fail")
    subtask_results.append(failed)
    error = NornirSubTaskError(task=SubtaskName("sub-fail"), result=subtask_results)

    portable = _round_trip(to_portable(error, "r1"))
    assert isinstance(portable, SubtaskErrorPayload)
    assert portable.task_name == "sub-fail"

    driver_host = Host(name="r1")
    rebuilt = from_portable(portable, driver_host)
    assert isinstance(rebuilt, NornirSubTaskError)
    assert str(rebuilt) == str(error)
    assert rebuilt.task.name == "sub-fail"
    assert rebuilt.result.name == "sub-fail"
    assert rebuilt.result[0].host is driver_host
    assert str(rebuilt.result[0].exception) == "boom"
