"""The functions that run on the driver in place of the user's task (research R1, R2, R12).

A relay sends one host's `TaskCall` to the worker that serves the host and turns the worker's
wire events back into what Nornir expects from the task: partial results are yielded,
subtask events fire the processors' subtask hooks with a stand-in subtask, and the final
event gives the subtask results and the top result.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Generator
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


def sync_relay(
    task: Task, call: TaskCall, worker: Any, stopped: threading.Event
) -> Generator[PartialResult, None, Result]:
    """Run `call` on `worker` and relay its events for `task`, the host's `RemoteTask`.

    Yields the top-level partial results, so Nornir reports them and checkpoints after each;
    returns the top result, after adding the subtask results to `task.results`.
    """
    host = task.host
    stream = worker.run.remote(call)
    subtasks: list[Task] = []
    stand_ins: dict[str, Task] = {}
    while True:
        event = _next_event(stream, task, stopped)
        if event is None:
            msg = f"the worker ended the call for host {host.name!r} without a final result"
            raise RuntimeError(msg)
        if isinstance(event, WirePartial):
            partial = PartialResult(host, event.result, event.progress)
            if subtasks:
                report_subtask_partial(subtasks[-1], partial)
            else:
                yield partial
        elif isinstance(event, WireSubtaskStarted):
            parent = subtasks[-1] if subtasks else task
            subtask = start_stand_in_subtask(parent, host, event.name, event.severity_level, event.params)
            subtasks.append(subtask)
            stand_ins[event.name] = subtask
        elif isinstance(event, WireSubtaskCompleted):
            results = _attach_stand_ins(rebuild_results(event.results, host, event.name), stand_ins)
            complete_stand_in_subtask(subtasks.pop(), results)
        elif isinstance(event, WireFinal):
            return _final_result(task, event, stand_ins)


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
