"""Simulated Nornir tasks, sync and async, used to compare `RayRunner` with the Nornir runners.

Each sync task has an async counterpart whose name starts with `a`. They live in an importable
module, so Ray workers load them by reference rather than by value.

Failing tasks pick their hosts with `fail_hosts`, a collection of host names. Tasks that count
their own calls record them in `SessionCounter` under the task name given by `count_as`, so a
test can prove a task ran once per host and was never retried.
"""

from __future__ import annotations

import asyncio
import os
import threading
import time
from collections.abc import AsyncIterator, Callable, Collection, Generator
from pathlib import Path
from typing import Any

import ray
from nornir.core.exceptions import NornirSubTaskError
from nornir.core.task import PartialResult, Result, Task

from sim.connection import aget_session, get_session
from sim.counter import get_counter

BOOM = "boom"


class UnpicklableError(Exception):
    """An exception that `pickle` cannot serialize, because it holds a lock."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.lock = threading.Lock()


def _check_failure(task: Task, fail_hosts: Collection[str]) -> None:
    if task.host.name in fail_hosts:
        raise ValueError(BOOM)


# Return a value, or fail on chosen hosts.


def return_value(task: Task, value: Any = None, fail_hosts: Collection[str] = ()) -> Result:
    """Return `value`, or `"<host>-ok"` when no value is given; raise `ValueError` on `fail_hosts`."""
    _check_failure(task, fail_hosts)
    return Result(host=task.host, result=f"{task.host.name}-ok" if value is None else value)


async def areturn_value(task: Task, value: Any = None, fail_hosts: Collection[str] = ()) -> Result:
    """Async `return_value`."""
    await asyncio.sleep(0)
    _check_failure(task, fail_hosts)
    return Result(host=task.host, result=f"{task.host.name}-ok" if value is None else value)


def changed_value(task: Task) -> Result:
    """Return a result with `changed`, `diff` and an extra attribute set."""
    return Result(host=task.host, result=task.host.name, changed=True, diff=f"+{task.host.name}", extra="x")


async def achanged_value(task: Task) -> Result:
    """Async `changed_value`."""
    await asyncio.sleep(0)
    return Result(host=task.host, result=task.host.name, changed=True, diff=f"+{task.host.name}", extra="x")


def fail(task: Task, fail_hosts: Collection[str] | None = None) -> Result:
    """Raise `ValueError("boom")` on `fail_hosts`, or on every host when it is `None`."""
    if fail_hosts is None or task.host.name in fail_hosts:
        raise ValueError(BOOM)
    return Result(host=task.host, result="ok")


async def afail(task: Task, fail_hosts: Collection[str] | None = None) -> Result:
    """Async `fail`."""
    await asyncio.sleep(0)
    if fail_hosts is None or task.host.name in fail_hosts:
        raise ValueError(BOOM)
    return Result(host=task.host, result="ok")


# Report progress.


def report_progress(task: Task, steps: int = 3, fail_hosts: Collection[str] = ()) -> Generator[Any, None, str]:
    """Yield `steps` partial results with a progress fraction, then return `"done"`."""
    for step in range(steps):
        yield PartialResult(task.host, result=f"step {step}", progress=(step + 1) / steps)
    _check_failure(task, fail_hosts)
    return "done"


async def areport_progress(task: Task, steps: int = 3, fail_hosts: Collection[str] = ()) -> AsyncIterator[Any]:
    """Async `report_progress`; an async generator ends by yielding its `Result`."""
    for step in range(steps):
        await asyncio.sleep(0)
        yield PartialResult(task.host, result=f"step {step}", progress=(step + 1) / steps)
    _check_failure(task, fail_hosts)
    yield Result(host=task.host, result="done")


# Run subtasks.


def with_subtasks(task: Task, count: int = 2, fail_hosts: Collection[str] = ()) -> Result:
    """Run `return_value` as `count` subtasks, then a progress subtask, and return their values."""
    values = []
    for index in range(count):
        values.append(task.run(return_value, name=f"sub-{index}", value=index).result)
    task.run(report_progress, name="sub-progress", steps=2)
    _check_failure(task, fail_hosts)
    return Result(host=task.host, result=values)


async def awith_subtasks(task: Task, count: int = 2, fail_hosts: Collection[str] = ()) -> Result:
    """Async `with_subtasks`."""
    values = []
    for index in range(count):
        values.append((await task.arun(areturn_value, name=f"sub-{index}", value=index)).result)
    await task.arun(areport_progress, name="sub-progress", steps=2)
    _check_failure(task, fail_hosts)
    return Result(host=task.host, result=values)


def failing_subtask(task: Task) -> Result:
    """Run a subtask that fails; Nornir raises `NornirSubTaskError` in the parent."""
    task.run(fail, name="sub-fail")
    return Result(host=task.host, result="not reached")


async def afailing_subtask(task: Task) -> Result:
    """Async `failing_subtask`."""
    await task.arun(afail, name="sub-fail")
    return Result(host=task.host, result="not reached")


# Checkpoints and blocking.


def checkpoint_loop(task: Task, iterations: int = 5, interval: float = 0.01) -> Result:
    """Sleep `interval` seconds `iterations` times, calling `task.checkpoint()` after each."""
    done = 0
    for _ in range(iterations):
        time.sleep(interval)
        task.checkpoint()
        done += 1
    return Result(host=task.host, result=done)


async def acheckpoint_loop(task: Task, iterations: int = 5, interval: float = 0.01) -> Result:
    """Async `checkpoint_loop`, with `asyncio.sleep`."""
    done = 0
    for _ in range(iterations):
        await asyncio.sleep(interval)
        task.checkpoint()
        done += 1
    return Result(host=task.host, result=done)


def block(task: Task, seconds: float = 1.0) -> Result:
    """Block the thread for `seconds` with `time.sleep`, with no checkpoint."""
    time.sleep(seconds)
    return Result(host=task.host, result=seconds)


async def ablock(task: Task, seconds: float = 1.0) -> Result:
    """Wait `seconds` with `asyncio.sleep`, with no checkpoint."""
    await asyncio.sleep(seconds)
    return Result(host=task.host, result=seconds)


def report_pid_then_block(task: Task, pid_dir: str, seconds: float = 3.0, count_as: str = "report_pid") -> Result:
    """Record one call, write the worker's process ID to `<pid_dir>/<host>`, then block `seconds`.

    A test reads the file to find, and kill, the worker process that runs the host.
    """
    ray.get(get_counter().record_call.remote(task.host.name, count_as))
    path = Path(pid_dir) / task.host.name
    partial = path.with_suffix(".tmp")
    partial.write_text(str(os.getpid()))
    partial.replace(path)
    time.sleep(seconds)
    return Result(host=task.host, result=os.getpid())


async def areport_pid_then_block(
    task: Task, pid_dir: str, seconds: float = 3.0, count_as: str = "report_pid"
) -> Result:
    """Async `report_pid_then_block`, waiting with `asyncio.sleep`."""
    await get_counter().record_call.remote(task.host.name, count_as)
    path = Path(pid_dir) / task.host.name
    partial = path.with_suffix(".tmp")
    partial.write_text(str(os.getpid()))
    partial.replace(path)
    await asyncio.sleep(seconds)
    return Result(host=task.host, result=os.getpid())


# Connections.


def use_connection(task: Task, command: str = "show version") -> Result:
    """Send `command` through the host's `sim` session, opening it when needed."""
    session = get_session(task)
    return Result(host=task.host, result=session.send(command), session_id=session.session_id)


async def ause_connection(task: Task, command: str = "show version") -> Result:
    """Send `command` through the host's `sim_async` session, opening it when needed."""
    session = await aget_session(task)
    return Result(host=task.host, result=session.send(command), session_id=session.session_id)


def hold_session(task: Task, seconds: float = 0.2) -> Result:
    """Use the host's `sim` session for `seconds`; record an overlap when another call uses it too."""
    session = get_session(task)
    if session.enter():
        ray.get(get_counter().record_overlap.remote(task.host.name))
    try:
        time.sleep(seconds)
    finally:
        session.leave()
    return Result(host=task.host, result=session.session_id)


def report_worker(task: Task) -> Result:
    """Open or reuse the host's `sim` session and return the ID of the Ray actor that runs the task."""
    session = get_session(task)
    return Result(
        host=task.host,
        result=ray.get_runtime_context().get_actor_id(),
        session_id=session.session_id,
    )


# Call counting.


def count_call(task: Task, count_as: str = "count_call", fail_hosts: Collection[str] = ()) -> Result:
    """Record one call for the host in `SessionCounter`, then fail on `fail_hosts`."""
    ray.get(get_counter().record_call.remote(task.host.name, count_as))
    _check_failure(task, fail_hosts)
    return Result(host=task.host, result="counted")


async def acount_call(task: Task, count_as: str = "acount_call", fail_hosts: Collection[str] = ()) -> Result:
    """Async `count_call`."""
    await get_counter().record_call.remote(task.host.name, count_as)
    _check_failure(task, fail_hosts)
    return Result(host=task.host, result="counted")


# Exceptions that cannot travel as they are.


def raise_unpicklable(task: Task) -> Result:
    """Raise `UnpicklableError`, which `pickle` cannot serialize."""
    msg = f"cannot pickle me on {task.host.name}"
    raise UnpicklableError(msg)


async def araise_unpicklable(task: Task) -> Result:
    """Async `raise_unpicklable`."""
    await asyncio.sleep(0)
    msg = f"cannot pickle me on {task.host.name}"
    raise UnpicklableError(msg)


# Nested subtasks.


def nested_subtasks(task: Task) -> Result:
    """Run `with_subtasks` as a subtask, so the host's results hold a nested `MultiResult`."""
    task.run(with_subtasks, name="inner")
    return Result(host=task.host, result="outer")


async def anested_subtasks(task: Task) -> Result:
    """Async `nested_subtasks`."""
    await task.arun(awith_subtasks, name="inner")
    return Result(host=task.host, result="outer")


# Wait for a test to open a gate, then run another task.


def _wait_for_gate(gate: str, timeout: float) -> None:
    path = Path(gate)
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() >= deadline:
            msg = f"gate {gate} was not opened within {timeout} seconds"
            raise TimeoutError(msg)
        time.sleep(0.01)


def gated(task: Task, gate: str, inner: Callable[..., Any], timeout: float = 30.0, **params: Any) -> Any:
    """Wait until the file `gate` exists, then return `inner(task, **params)`.

    A test that calls `RunHandle.events()` after `submit` creates the file once it has
    subscribed, so no host produces an event before the subscription. Use `gated_generator`
    when `inner` is a generator function.
    """
    _wait_for_gate(gate, timeout)
    return inner(task, **params)


def gated_generator(
    task: Task, gate: str, inner: Callable[..., Generator[Any, None, Any]], timeout: float = 30.0, **params: Any
) -> Generator[Any, None, Any]:
    """`gated` for a generator function `inner`: yield its partial results, then return its value."""
    _wait_for_gate(gate, timeout)
    return (yield from inner(task, **params))


# Cancellation and deadlines.


def _mark(marker_dir: str, host: str) -> None:
    path = Path(marker_dir) / host
    partial = path.with_suffix(".tmp")
    partial.write_text(str(os.getpid()))
    partial.replace(path)


def subtasks_then_wait(
    task: Task, marker_dir: str, count: int = 2, seconds: float = 30.0, interval: float = 0.02
) -> Result:
    """Open the host's `sim` session, run `count` subtasks, write `<marker_dir>/<host>`, then wait.

    The wait lasts `seconds` and calls `task.checkpoint()` every `interval`, so a cancelled run
    stops it at the next checkpoint. A test reads the marker files to cancel once every host
    has completed its subtasks.
    """
    get_session(task)
    for index in range(count):
        task.run(return_value, name=f"sub-{index}", value=index)
    _mark(marker_dir, task.host.name)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        time.sleep(interval)
        task.checkpoint()
    return Result(host=task.host, result="not cancelled")


async def asubtasks_then_wait(task: Task, marker_dir: str, count: int = 2, seconds: float = 30.0) -> Result:
    """Async `subtasks_then_wait`: the wait is one `asyncio.sleep`, with no checkpoint."""
    await aget_session(task)
    for index in range(count):
        await task.arun(areturn_value, name=f"sub-{index}", value=index)
    _mark(marker_dir, task.host.name)
    await asyncio.sleep(seconds)
    return Result(host=task.host, result="not cancelled")


def session_then_block(task: Task, block_hosts: Collection[str] = (), seconds: float = 10.0) -> Result:
    """Open or reuse the host's `sim` session; on `block_hosts`, then block `seconds` with no checkpoint."""
    session = get_session(task)
    if task.host.name in block_hosts:
        time.sleep(seconds)
        return Result(host=task.host, result="late", session_id=session.session_id)
    return Result(host=task.host, result="on time", session_id=session.session_id)


async def asession_then_block(task: Task, block_hosts: Collection[str] = (), seconds: float = 10.0) -> Result:
    """Async `session_then_block`, with the `sim_async` session and `asyncio.sleep`."""
    session = await aget_session(task)
    if task.host.name in block_hosts:
        await asyncio.sleep(seconds)
        return Result(host=task.host, result="late", session_id=session.session_id)
    return Result(host=task.host, result="on time", session_id=session.session_id)


# Subtasks that run at the same time, or under the same name.


async def _aping(
    task: Task, label: str, mine: asyncio.Event, theirs: asyncio.Event, steps: int = 2
) -> AsyncIterator[PartialResult | Result]:
    """Report `steps` partial results named after `label`, taking turns with another `_aping` subtask."""
    for step in range(steps):
        await mine.wait()
        mine.clear()
        yield PartialResult(task.host, result=f"{label} {step}")
        theirs.set()
    yield Result(host=task.host, result=label)


async def aconcurrent_subtasks(task: Task) -> Result:
    """Run the subtasks `left` and `right` at the same time; their partial results alternate."""
    left, right = asyncio.Event(), asyncio.Event()
    left.set()
    results = await asyncio.gather(
        task.arun(_aping, name="left", label="left", mine=left, theirs=right),
        task.arun(_aping, name="right", label="right", mine=right, theirs=left),
    )
    return Result(host=task.host, result=[result.result for result in results])


def first_of_repeated_subtasks_fails(task: Task) -> Result:
    """Run the subtask `step` twice: the first run fails, the second succeeds; then raise the first failure."""
    first: NornirSubTaskError | None = None
    try:
        task.run(fail, name="step")
    except NornirSubTaskError as error:
        first = error
    task.run(return_value, name="step", value="ok")
    if first is not None:
        raise first
    return Result(host=task.host, result="not reached")


async def afirst_of_repeated_subtasks_fails(task: Task) -> Result:
    """Async `first_of_repeated_subtasks_fails`."""
    first: NornirSubTaskError | None = None
    try:
        await task.arun(afail, name="step")
    except NornirSubTaskError as error:
        first = error
    await task.arun(areturn_value, name="step", value="ok")
    if first is not None:
        raise first
    return Result(host=task.host, result="not reached")


# Tasks that change the host's inventory data.


def count_runs_in_data(task: Task, key: str = "runs") -> Result:
    """Add one to `host.data[key]` through the host's `sim` session, and return the session ID."""
    session = get_session(task)
    task.host.data[key] = task.host.data.get(key, 0) + 1
    return Result(host=task.host, result=task.host.data[key], session_id=session.session_id)


async def acount_runs_in_data(task: Task, key: str = "runs") -> Result:
    """Async `count_runs_in_data`, with the `sim_async` session."""
    session = await aget_session(task)
    task.host.data[key] = task.host.data.get(key, 0) + 1
    return Result(host=task.host, result=task.host.data[key], session_id=session.session_id)


def subtasks_then_sleep(task: Task, marker_dir: str, count: int = 2, seconds: float = 30.0) -> Result:
    """`subtasks_then_wait` without checkpoints: after the marker, sleep `seconds` in one call."""
    get_session(task)
    for index in range(count):
        task.run(return_value, name=f"sub-{index}", value=index)
    _mark(marker_dir, task.host.name)
    time.sleep(seconds)
    return Result(host=task.host, result="not cancelled")


# Results that cannot be read on the worker.


class UnreadableResult(Result):
    """A `Result` whose `diff` raises when read, so the worker cannot send it to the driver."""

    @property
    def diff(self) -> str:
        msg = "cannot read diff"
        raise RuntimeError(msg)

    @diff.setter
    def diff(self, value: str) -> None:
        pass


def return_unreadable(task: Task) -> Result:
    """Return an `UnreadableResult`."""
    return UnreadableResult(host=task.host, result="unreadable")


async def areturn_unreadable(task: Task) -> Result:
    """Async `return_unreadable`."""
    await asyncio.sleep(0)
    return UnreadableResult(host=task.host, result="unreadable")
