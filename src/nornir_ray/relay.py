"""The functions that run on the driver in place of the user's task (research R1, R2, R12).

A relay sends one host's `TaskCall` to the worker that serves the host and turns the worker's
wire events back into what Nornir expects from the task. The sync relay is a generator that
waits with `ray.wait` and checkpoints between waits; the async relay is an async generator that
awaits the worker's stream on the caller's event loop. In both, partial results are yielded,
subtask events fire the processors' subtask hooks with a stand-in subtask, and the final
event gives the subtask results and the top result.
"""

from __future__ import annotations

import threading
from collections.abc import AsyncGenerator, Callable, Generator
from dataclasses import dataclass, field
from typing import Any

import ray
from nornir.core.exceptions import NornirSubTaskError
from nornir.core.task import MultiResult, PartialResult, Result, Task

from nornir_ray._nornir_adapter import (
    complete_stand_in_subtask,
    report_subtask_partial,
    start_stand_in_subtask,
)
from nornir_ray.pool import Placement
from nornir_ray.wire import (
    SubtaskName,
    TaskCall,
    WireEvent,
    WireFinal,
    WirePartial,
    WireSubtaskCompleted,
    WireSubtaskStarted,
    rebuild_results,
)

#: Seconds the sync relay waits for the next event before it calls `task.checkpoint()` again.
POLL_INTERVAL = 0.2


@dataclass(frozen=True)
class RunDispatcher:
    """Sends the calls of one run to the workers chosen by `placement` (the `Dispatcher` of `RemoteTask`)."""

    placement: Placement
    site_key: str | None
    stopped: threading.Event = field(default_factory=threading.Event)

    def relay(self, call: TaskCall) -> Callable[..., Any]:
        worker = self.placement.worker_for(call.host.name)
        if call.asynchronous:

            async def arelay(task: Task, **_params: Any) -> AsyncGenerator[PartialResult | Result, None]:
                async for item in async_relay(task, call, worker):
                    yield item

            return arelay

        def relay(task: Task, **_params: Any) -> Generator[PartialResult, None, Result]:
            return sync_relay(task, call, worker, self.stopped)

        return relay

    def stop(self) -> None:
        """Make the relays of this run stop waiting, because the run was interrupted on the driver.

        Without it, a `KeyboardInterrupt` or `SystemExit` during a run would leave the relay
        threads waiting for their workers, and the process would wait for them before it exits.
        """
        self.stopped.set()


class RunInterruptedError(RuntimeError):
    """The run was interrupted on the driver while the host's call was in progress."""


def _next_event(stream: Any, task: Task, stopped: threading.Event) -> WireEvent | None:
    """Return the next event of `stream`, or `None` when it ended; checkpoint while waiting."""
    while True:
        if stopped.is_set():
            msg = f"the run was interrupted on the driver while host {task.host.name!r} was running"
            raise RunInterruptedError(msg)
        ready, _ = ray.wait([stream], timeout=POLL_INTERVAL)
        if ready:
            try:
                ref = next(stream)
            except StopIteration:
                return None
            return ray.get(ref)
        task.checkpoint()


class _CallEvents:
    """Turns the wire events of one host's call into what Nornir expects from `task`, the host's `RemoteTask`."""

    def __init__(self, task: Task) -> None:
        self.task = task
        self.host = task.host
        self.subtasks: list[Task] = []
        self.stand_ins: dict[str, Task] = {}

    def handle(self, event: WireEvent) -> PartialResult | Result | None:
        """Handle `event`; return a top-level partial result to report, the top result, or `None`.

        Subtask events fire the processors' subtask hooks with a stand-in subtask, and a subtask's
        partial results are reported through its stand-in. The final event adds the subtask
        results to `task.results` and gives the top result.
        """
        host = self.host
        if isinstance(event, WirePartial):
            partial = PartialResult(host, event.result, event.progress)
            if not self.subtasks:
                return partial
            report_subtask_partial(self.subtasks[-1], partial)
        elif isinstance(event, WireSubtaskStarted):
            parent = self.subtasks[-1] if self.subtasks else self.task
            subtask = start_stand_in_subtask(parent, host, event.name, event.severity_level, event.params)
            self.subtasks.append(subtask)
            self.stand_ins[event.name] = subtask
        elif isinstance(event, WireSubtaskCompleted):
            results = _attach_stand_ins(rebuild_results(event.results, host, event.name), self.stand_ins)
            complete_stand_in_subtask(self.subtasks.pop(), results)
        elif isinstance(event, WireFinal):
            return _final_result(self.task, event, self.stand_ins)
        return None

    def missing_final(self) -> RuntimeError:
        msg = f"the worker ended the call for host {self.host.name!r} without a final result"
        return RuntimeError(msg)


def sync_relay(
    task: Task, call: TaskCall, worker: Any, stopped: threading.Event
) -> Generator[PartialResult, None, Result]:
    """Run `call` on `worker` and relay its events for `task`, the host's `RemoteTask`.

    Yields the top-level partial results, so Nornir reports them and checkpoints after each;
    returns the top result, after adding the subtask results to `task.results`.
    """
    events = _CallEvents(task)
    stream = worker.run.remote(call)
    while True:
        event = _next_event(stream, task, stopped)
        if event is None:
            raise events.missing_final()
        handled = events.handle(event)
        if isinstance(handled, Result):
            return handled
        if handled is not None:
            yield handled


async def async_relay(task: Task, call: TaskCall, worker: Any) -> AsyncGenerator[PartialResult | Result, None]:
    """Run `call` on `worker` and relay its events for `task`, on the caller's event loop.

    Yields the top-level partial results, then the top result: an async generator task ends by
    yielding its `Result`. Cancelling the host's asyncio task stops the relay at once.
    """
    events = _CallEvents(task)
    async for ref in worker.run.remote(call):
        handled = events.handle(await ref)
        if handled is not None:
            yield handled
        if isinstance(handled, Result):
            return
    raise events.missing_final()


def _attach_stand_ins(results: MultiResult, stand_ins: dict[str, Task]) -> MultiResult:
    """Put the stand-in subtasks in the rebuilt `NornirSubTaskError`s of `results`, by subtask name."""
    for entry in results:
        if isinstance(entry, MultiResult):
            _attach_stand_ins(entry, stand_ins)
            continue
        error = entry.exception
        if isinstance(error, NornirSubTaskError) and isinstance(error.task, SubtaskName):
            error.task = stand_ins.get(error.task.name, error.task)
    return results


def _final_result(task: Task, event: WireFinal, stand_ins: dict[str, Task]) -> Result:
    """Add the subtask results of `event` to `task.results` and return its top result."""
    results = _attach_stand_ins(rebuild_results(event.results, task.host, task.name), stand_ins)
    top = results[0]
    for entry in results[1:]:
        task.results.append(entry)
    return top
