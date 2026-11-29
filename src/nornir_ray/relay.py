"""The functions that run on the driver in place of the user's task (research R1, R2, R12).

A relay sends one host's `TaskCall` to the worker that serves the host and turns the worker's
wire events back into what Nornir expects from the task. The sync relay is a generator that
waits with `ray.wait` and checkpoints between waits; the async relay is an async generator that
awaits the worker's stream on the caller's event loop. In both, partial results are yielded,
subtask events fire the processors' subtask hooks with a stand-in subtask, and the final
event gives the subtask results and the top result.

Cancellation (research R6): the run's cancel callback sends `cancel` for every call still
running. A cancelled relay waits for the worker's final result, so the host's record holds the
subtask results completed before the interruption, as with the built-in runners. Deadlines
(research R7): a sync relay whose host passed its deadline sends `abandon` and returns at once,
since Nornir already recorded the host; an async deadline cancels the relay, which is handled
as a cancellation.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import AsyncGenerator, Callable, Generator
from dataclasses import dataclass, field
from typing import Any

import ray
from nornir.core.exceptions import NornirSubTaskError, TaskCancelledError, TaskInterruptedError, TaskTimeoutError
from nornir.core.task import MultiResult, PartialResult, Result, Task
from ray.exceptions import ActorUnavailableError, RayActorError

from nornir_ray._nornir_adapter import (
    complete_stand_in_subtask,
    report_subtask_partial,
    start_stand_in_subtask,
)
from nornir_ray.errors import WorkerDiedError
from nornir_ray.pool import Placement
from nornir_ray.results import RAY_ATTRIBUTE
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

logger = logging.getLogger(__name__)

#: Errors Ray raises on a call's stream when the worker process is gone (`ActorDiedError` is a
#: `RayActorError`).
WORKER_GONE_ERRORS = (RayActorError, ActorUnavailableError)

#: Called with the worker identity and handle when a worker died during a call.
WorkerDied = Callable[[str, Any], None]


def _ignore_death(identity: str, handle: Any) -> None:
    pass


def _ignore_release(placement: Placement) -> None:
    pass


#: Seconds the sync relay waits for the next event before it calls `task.checkpoint()` again.
POLL_INTERVAL = 0.2

#: Seconds a cancelled async relay waits for the worker's final result (research R6).
CANCEL_GRACE = 5.0


class RunningCalls:
    """The calls of one run that are still running, by `call_id`, so a cancellation reaches each of them."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._calls: dict[str, WorkerRef] = {}

    def add(self, call_id: str, worker: WorkerRef) -> None:
        with self._lock:
            self._calls[call_id] = worker

    def discard(self, call_id: str) -> None:
        with self._lock:
            self._calls.pop(call_id, None)

    def cancel_all(self) -> None:
        """Send `cancel` to the worker of every running call; does not wait for the workers."""
        with self._lock:
            calls = list(self._calls.items())
        for call_id, worker in calls:
            worker.cancel(call_id)


@dataclass(frozen=True)
class RunDispatcher:
    """Sends the calls of one run to the workers chosen by `placement` (the `Dispatcher` of `RemoteTask`)."""

    placement: Placement
    site_key: str | None
    on_worker_died: WorkerDied = _ignore_death
    on_finished: Callable[[Placement], None] = _ignore_release
    stopped: threading.Event = field(default_factory=threading.Event)
    calls: RunningCalls = field(default_factory=RunningCalls)

    def relay(self, call: TaskCall) -> Callable[..., Any]:
        identity = self.placement.assignment[call.host.name]
        worker = WorkerRef(identity, self.placement.workers[identity], self.on_worker_died)
        if call.asynchronous:

            async def arelay(task: Task, **_params: Any) -> AsyncGenerator[PartialResult | Result, None]:
                async for item in async_relay(task, call, worker, self.calls):
                    yield item

            return arelay

        def relay(task: Task, **_params: Any) -> Generator[PartialResult, None, Result]:
            return sync_relay(task, call, worker, self.stopped, self.calls)

        return relay

    def cancel(self) -> None:
        """Send `cancel` for every call of the run still running: the run's cancel callback (research R6)."""
        self.calls.cancel_all()

    def finish(self) -> None:
        """Tell the pool the run no longer uses its workers, so they may be retired at a later run."""
        self.on_finished(self.placement)

    def stop(self) -> None:
        """Make the relays of this run stop waiting, because the run was interrupted on the driver.

        Without it, a `KeyboardInterrupt` or `SystemExit` during a run would leave the relay
        threads waiting for their workers, and the process would wait for them before it exits.
        """
        self.stopped.set()


@dataclass(frozen=True)
class WorkerRef:
    """The worker that serves a host: its identity, its handle, and what to do when it dies."""

    identity: str
    handle: Any
    on_died: WorkerDied = _ignore_death

    def died(self, host: str, error: BaseException) -> WorkerDiedError:
        """Empty the worker's slot and return the error recorded for `host` (FR-017)."""
        self.on_died(self.identity, self.handle)
        node = self.identity.rsplit("/", 1)[0]
        return WorkerDiedError(host, node, self.identity, f"{type(error).__name__}: {error}")

    def cancel(self, call_id: str) -> None:
        """Send `cancel(call_id)` to the worker; does not wait for it."""
        self._send("cancel", call_id)

    def abandon(self, call_id: str) -> None:
        """Send `abandon(call_id)` to the worker; does not wait for it."""
        self._send("abandon", call_id)

    def _send(self, method: str, call_id: str) -> None:
        try:
            getattr(self.handle, method).remote(call_id)
        except Exception:  # the worker may be gone; its calls then report its death
            logger.debug("Sending %s for call %s to worker %s failed", method, call_id, self.identity, exc_info=True)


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
    task: Task, call: TaskCall, worker: WorkerRef, stopped: threading.Event, calls: RunningCalls
) -> Generator[PartialResult, None, Result]:
    """Run `call` on `worker` and relay its events for `task`, the host's `RemoteTask`.

    Yields the top-level partial results, so Nornir reports them and checkpoints after each;
    returns the top result, after adding the subtask results to `task.results`. When the
    worker dies, raises `WorkerDiedError` for the host and empties the worker's slot.

    When the host is cancelled (`TaskCancelledError` from a checkpoint), sends `cancel`, waits
    for the worker's final result to add the completed subtask results to `task.results`, then
    raises the cancellation. When the host passes its deadline (`TaskTimeoutError`), sends
    `abandon` and raises at once: Nornir already recorded the host (research R6, R7).
    """
    events = _CallEvents(task)
    stream = worker.handle.run.remote(call)
    calls.add(call.call_id, worker)
    try:
        while True:
            try:
                event = _next_event(stream, task, stopped)
            except WORKER_GONE_ERRORS as error:
                raise worker.died(task.host.name, error) from error
            if event is None:
                raise events.missing_final()
            handled = events.handle(event)
            if isinstance(handled, Result):
                return handled
            if handled is not None:
                yield handled
    except TaskTimeoutError:
        worker.abandon(call.call_id)
        raise
    except TaskCancelledError:
        worker.cancel(call.call_id)
        _await_final(stream, events, worker, stopped)
        raise
    finally:
        calls.discard(call.call_id)


def _await_final(stream: Any, events: _CallEvents, worker: WorkerRef, stopped: threading.Event) -> None:
    """Handle the events of a cancelled call until its final result, which adds its subtask results.

    Top-level partial results are dropped: the host is already interrupted. The task stops at
    its next checkpoint on the worker, as with `ThreadedRunner`, so this waits as long as the
    task runs until then.
    """
    while True:
        try:
            event = _next_event(stream, events.task, stopped)
        except WORKER_GONE_ERRORS as error:
            worker.died(events.host.name, error)
            return
        if event is None or isinstance(events.handle(event), Result):
            return


class _StreamEnd:
    """Put on the queue of an async relay when the worker's stream ended."""


async def _pump(stream: Any, queue: asyncio.Queue[WireEvent | BaseException | _StreamEnd]) -> None:
    """Put each event of the worker's `stream` on `queue`, then the error that ended it or `_StreamEnd`.

    The relay reads the queue, not the stream: cancelling the relay while it waits then leaves
    the stream intact, and the relay can still read the worker's final result.
    """
    try:
        async for ref in stream:
            queue.put_nowait(await ref)
    except asyncio.CancelledError:
        raise
    except BaseException as error:  # handed to the relay, which raises it for the host
        queue.put_nowait(error)
        return
    queue.put_nowait(_StreamEnd())


async def async_relay(
    task: Task, call: TaskCall, worker: WorkerRef, calls: RunningCalls
) -> AsyncGenerator[PartialResult | Result, None]:
    """Run `call` on `worker` and relay its events for `task`, on the caller's event loop.

    Yields the top-level partial results, then the top result: an async generator task ends by
    yielding its `Result`. When the worker dies, raises `WorkerDiedError` for the host and
    empties the worker's slot.

    When the host's asyncio task is cancelled (cancellation or deadline), sends `cancel`, waits
    up to `CANCEL_GRACE` seconds for the worker's final result to add the completed subtask
    results to `task.results`, then re-raises the cancellation (research R6).
    """
    events = _CallEvents(task)
    queue: asyncio.Queue[WireEvent | BaseException | _StreamEnd] = asyncio.Queue()
    pump = asyncio.ensure_future(_pump(worker.handle.run.remote(call), queue))
    calls.add(call.call_id, worker)
    try:
        while True:
            item = await queue.get()
            if isinstance(item, _StreamEnd):
                raise events.missing_final()
            if isinstance(item, WORKER_GONE_ERRORS):
                raise worker.died(task.host.name, item) from item
            if isinstance(item, BaseException):
                raise item
            handled = events.handle(item)
            if handled is not None:
                yield handled
            if isinstance(handled, Result):
                return
    except (asyncio.CancelledError, TaskInterruptedError):
        worker.cancel(call.call_id)
        await _await_final_async(queue, events, worker)
        raise
    finally:
        calls.discard(call.call_id)
        if not pump.done():
            pump.cancel()


async def _await_final_async(
    queue: asyncio.Queue[WireEvent | BaseException | _StreamEnd], events: _CallEvents, worker: WorkerRef
) -> None:
    """Handle the events of a cancelled async call until its final result, for at most `CANCEL_GRACE` seconds."""

    async def drain() -> None:
        while True:
            item = await queue.get()
            if isinstance(item, _StreamEnd):
                return
            if isinstance(item, BaseException):
                if isinstance(item, WORKER_GONE_ERRORS):
                    worker.died(events.host.name, item)
                return
            if isinstance(events.handle(item), Result):
                return

    waiter = asyncio.ensure_future(drain())
    try:
        # `asyncio.wait` neither cancels `waiter` on timeout nor depends on the pending cancellation.
        await asyncio.wait({waiter}, timeout=CANCEL_GRACE)
    finally:
        if not waiter.done():
            waiter.cancel()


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
    """Add the subtask results of `event` to `task.results` and return its top result.

    The top result gets the attribute `ray`, where the host ran (FR-023, research R13). Subtask
    results do not.
    """
    results = _attach_stand_ins(rebuild_results(event.results, task.host, task.name), stand_ins)
    top = results[0]
    setattr(top, RAY_ATTRIBUTE, event.location)
    for entry in results[1:]:
        task.results.append(entry)
    return top
