"""`TaskWorker`: the Ray actor that runs hosts' tasks on a node (research R3).

One worker serves many hosts. It keeps a `HostSlot` per host, so a host's sessions stay open
between calls, and runs each call through a worker-local Nornir `RunContext` without
deadlines: the driver applies the deadlines. What a call reports while it runs (partial
results, subtask events) and its final results are streamed back as wire events
(contracts/worker-protocol.md).

Sync calls run on the worker's threads; async calls run on the actor's event loop; both share
the `hosts_per_worker` places. For an Operation, the worker runs the task of its own
`OperationRegistry`, which holds the tasks registered through entry points (research R2).
Methods of the `control` concurrency group run on their own event loop, so they answer while
`run` calls are busy.

`cancel` stops a call the way the built-in runners stop a host: a sync task at its next
checkpoint, an async task at the call it awaits; the call still ends with its `WireFinal`
(research R6). `abandon` gives up a sync call whose host passed its deadline on the driver:
its stream ends without a `WireFinal`, its host's slot is dropped so the next call opens new
sessions, and its thread is counted in `abandoned_running` until it returns (research R7).

A task that changes `host.data` changes the worker's copy of the host. The call's `WireFinal`
then carries the new data, the driver applies it to its own host, and the next call says so in
`TaskCall.replaces`: the worker keeps its host and the host's sessions.

Every call that is not abandoned ends with a `WireFinal`. When the worker cannot build it from
the task's results, it sends the error that prevented it as the host's failure; when even that
fails, the stream ends without a `WireFinal` and the driver fails the host.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import logging
import threading
import traceback
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, TypeVar

import ray
from nornir.core import Nornir
from nornir.core.exceptions import OperationError
from nornir.core.inventory import Groups, Host, Hosts, Inventory
from nornir.core.operations import OperationRegistry
from nornir.core.plugins.connections import CapabilityConnectionPluginRegister, ConnectionPluginRegister
from nornir.core.processor import Processors
from nornir.core.run import RunContext
from nornir.core.task import MultiResult, PartialResult, Result, Task
from ray import cloudpickle
from ray.actor import ActorClass

from nornir_ray.errors import OperationTaskNotOnWorkerError
from nornir_ray.results import RunLocation
from nornir_ray.wire import (
    SUBTASK_ID_ATTRIBUTE,
    TaskCall,
    WireEvent,
    WireFinal,
    WirePartial,
    WireSubtaskCompleted,
    WireSubtaskStarted,
    subtask_id,
    task_qualname,
    wire_results,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

CONTROL = "control"
#: Threads of the `control` concurrency group. Ray accepts concurrency groups only in the
#: `ray.remote` decorator, not in `.options()`.
CONTROL_CONCURRENCY = 16


Emit = Callable[[WireEvent], None]


@dataclass(frozen=True)
class WorkerStatus:
    """What `ready()` and `status()` report about a worker."""

    worker_id: str
    node_id: str
    node_name: str
    abandoned_running: int
    active_calls: int


@dataclass
class HostSlot:
    """A host kept by the worker, with its open sessions (data-model.md `HostSlot`).

    After a task changed `host.data`, `fingerprint` is `None` and `replaced` holds the
    fingerprint of that call: the next call keeps the host when its `replaces` matches.
    """

    host: Host
    fingerprint: str | None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    replaced: str | None = None


@dataclass
class ActiveCall:
    """A call in progress on the worker, from the moment `run` receives it until its stream ends.

    `cancel` and `abandon` come from the `control` event loop, while the call runs on the main
    event loop and, for a sync call, on a worker thread; `lock` orders their changes.
    """

    call_id: str
    host: str
    loop: asyncio.AbstractEventLoop
    asynchronous: bool
    run: RunContext | None = None
    slot: HostSlot | None = None
    events: asyncio.Queue[WireEvent | None] | None = None
    job: asyncio.Future[None] | None = None
    cancelled: bool = False
    abandoned: bool = False
    #: The sync call's thread is running the task and the call was abandoned: it counts in
    #: `abandoned_running` until the thread returns.
    counted: bool = False
    started: bool = False
    finished: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock)

    def attach(self, run: RunContext, slot: HostSlot, events: asyncio.Queue[WireEvent | None]) -> None:
        """Keep the call's local run, slot and event queue; cancel the run at once if the call was cancelled."""
        with self.lock:
            self.run, self.slot, self.events = run, slot, events
            cancelled = self.cancelled
        if cancelled:
            run.cancel()

    def start(self) -> None:
        """Record that the call's thread or asyncio task started the task."""
        with self.lock:
            self.started = True

    def cancel(self) -> None:
        """Cancel the call's local run, and its asyncio task for an async call."""
        with self.lock:
            self.cancelled = True
            run, job = self.run, self.job
        if run is not None:
            # First the run, so the interrupted task records the cancellation (Nornir's `astart`
            # reads it when the asyncio task is cancelled).
            run.cancel()
        if job is not None:
            self.loop.call_soon_threadsafe(job.cancel)

    def abandon(self) -> bool:
        """Mark the call abandoned, cancel its local run and end its stream without a `WireFinal`.

        Returns:
            Whether the call's thread is still running the task, so it now counts as abandoned.

        """
        with self.lock:
            if self.abandoned or self.finished:
                return False
            self.abandoned = self.cancelled = True
            self.counted = self.started and not self.asynchronous
            run, events = self.run, self.events
        if run is not None:
            run.cancel()
        if events is not None:
            self.loop.call_soon_threadsafe(events.put_nowait, None)
        return self.counted

    def finish(self) -> bool:
        """Record that the call's thread returned.

        Returns:
            Whether the call counted as abandoned: its output is discarded.

        """
        with self.lock:
            self.finished = True
            return self.counted

    def emit_to(self, events: asyncio.Queue[WireEvent | None]) -> Emit:
        """Return the function that sends the call's events to `events` from any thread, until it is abandoned."""

        def emit(event: WireEvent) -> None:
            if not self.abandoned:
                self.loop.call_soon_threadsafe(events.put_nowait, event)

        return emit


class _EventForwarder:
    """Processor that turns the worker-side events of one call into wire events.

    Nornir calls it from the thread that runs the task. Top-level start and completion
    events are not forwarded: the driver fires them itself (research R12).
    """

    def __init__(self, emit: Emit) -> None:
        self._emit = emit
        self._numbers = itertools.count(1)

    def task_started(self, task: Task) -> None:
        pass

    def task_completed(self, task: Task, result: Any) -> None:
        pass

    def task_instance_started(self, task: Task, host: Host) -> None:
        pass

    def task_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        pass

    def subtask_instance_started(self, task: Task, host: Host) -> None:
        number = next(self._numbers)
        setattr(task, SUBTASK_ID_ATTRIBUTE, number)
        parent = subtask_id(task.parent_task) if task.parent_task is not None else None
        params = _sendable_params(task.params)
        self._emit(WireSubtaskStarted(task.name, task.severity_level, params, number, parent))

    def subtask_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        number = subtask_id(task)
        if number is None:  # started before this forwarder saw it; cannot be matched on the driver
            return
        self._emit(WireSubtaskCompleted(task.name, wire_results(result, host.name), number))

    def task_instance_progress(self, task: Task, host: Host, partial: PartialResult) -> None:
        self._emit(WirePartial(partial.result, partial.progress, partial.name, subtask_id(task)))


def _sendable_params(params: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of `params` taken now, or an empty dict when they cannot be serialized (research R12).

    A copy, because Ray serializes the event later, when objects in `params` (an
    `asyncio.Event` with waiters, for example) may no longer be serializable.
    """
    try:
        return cloudpickle.loads(cloudpickle.dumps(params))
    except Exception:  # any failure means the parameters cannot travel
        return {}


def _data_digest(host: Host) -> str | None:
    """Return a digest of `host.data`, or `None` when it cannot be serialized."""
    try:
        return hashlib.blake2b(cloudpickle.dumps(host.data)).hexdigest()
    except Exception:  # data that cannot travel is never sent back
        return None


def _changed_data(host: Host, before: str | None) -> dict[str, Any] | None:
    """Return a copy of `host.data` when it changed since its digest was `before`, otherwise `None`."""
    if before is None:
        return None
    try:
        payload = cloudpickle.dumps(host.data)
    except Exception:  # the task put data in the host that cannot travel
        logger.warning("Host %r: the task changed host.data, but it cannot be sent to the driver", host.name)
        return None
    if hashlib.blake2b(payload).hexdigest() == before:
        return None
    return cloudpickle.loads(payload)


def _log_failure(future: Future[None]) -> None:
    """Log an error that escaped a call's thread; the call's stream already ended."""
    error = future.exception()
    if error is not None:
        logger.error("A call's thread failed", exc_info=error)


def _local_nornir(host: Host, call: TaskCall, processors: Processors) -> Nornir:
    """Return a worker-side `Nornir` holding only `host`, with the driver's configuration."""
    inventory = Inventory(
        hosts=Hosts({host.name: host}),
        groups=Groups({group.name: group for group in host.groups}),
        defaults=host.defaults,
    )
    return Nornir(inventory=inventory, config=call.config, processors=processors)


def _failed_results(call: TaskCall, error: BaseException, text: str) -> MultiResult:
    """Return the results of a call that failed outside its task, as Nornir records a failed host."""
    failed = Result(call.host, result=text, failed=True, exception=error)
    failed.name = call.name
    failed.severity_level = logging.ERROR
    results = MultiResult(call.name)
    results.append(failed)
    return results


def _task_function(call: TaskCall) -> Callable[..., Any] | OperationTaskNotOnWorkerError:
    """Return the function to run for `call`.

    For an Operation, it is the task of the worker's own `OperationRegistry` for the
    Operation, platform and connection selected on the driver. When the worker has no task
    for them, or a task with another qualified name, return `OperationTaskNotOnWorkerError`.
    """
    operation = call.operation
    if operation is None:
        if call.fn is None:
            msg = f"the call for host {call.host.name!r} has neither a task nor an Operation"
            raise ValueError(msg)
        return call.fn
    try:
        registration = OperationRegistry.get(operation.operation, operation.platform, operation.connection)
    except OperationError:
        registration = None
    if registration is None or task_qualname(registration.task) != operation.task_qualname:
        return OperationTaskNotOnWorkerError(
            operation.operation, operation.platform, operation.connection, call.host.name
        )
    return registration.task


def _register_connection_plugins() -> None:
    """Register the connection plugins advertised by entry points, as `InitNornir` does on the driver.

    Ray sends the `TaskWorker` class by value, with copies of the objects its methods name.
    A module-level function is sent by reference, so the registers filled here are the ones
    Nornir reads on the worker.
    """
    ConnectionPluginRegister.auto_register()
    CapabilityConnectionPluginRegister.auto_register()


def _actor_class(cls: type[_T]) -> ActorClass[_T]:
    """Return `cls` as a Ray actor class with the `control` concurrency group."""
    # The typed overloads of `ray.remote` do not list `concurrency_groups`.
    return ray.remote(concurrency_groups={CONTROL: CONTROL_CONCURRENCY})(cls)  # ty: ignore[no-matching-overload]


def _node_name(node_id: str) -> str:
    for node in ray.nodes():
        if node.get("NodeID") == node_id:
            return node.get("NodeName") or node_id
    return node_id


@_actor_class
class TaskWorker:
    """Runs the calls of the hosts assigned to it, at most `hosts_per_worker` at once.

    Arguments:
        worker_id: `"<node_id>/<slot index>"` (data-model.md `WorkerId`)
        hosts_per_worker: calls admitted at once
        max_abandoned_calls: spare threads, so abandoned sync calls do not reduce capacity

    """

    def __init__(self, worker_id: str, hosts_per_worker: int, max_abandoned_calls: int) -> None:
        self._worker_id = worker_id
        self._node_id = ray.get_runtime_context().get_node_id()
        self._node_name = _node_name(self._node_id)
        self._executor = ThreadPoolExecutor(
            max_workers=hosts_per_worker + max_abandoned_calls, thread_name_prefix="nornir-ray-host"
        )
        self._admission = asyncio.Semaphore(hosts_per_worker)
        self._hosts: dict[str, HostSlot] = {}
        # `run` changes `_hosts` from the main event loop, `abandon` and `close` from the
        # `control` loop, which runs in another thread.
        self._hosts_lock = threading.Lock()
        self._calls: dict[str, ActiveCall] = {}
        self._abandoned_running = 0
        self._abandoned_lock = threading.Lock()
        _register_connection_plugins()

    def _status(self) -> WorkerStatus:
        return WorkerStatus(
            worker_id=self._worker_id,
            node_id=self._node_id,
            node_name=self._node_name,
            abandoned_running=self._abandoned_running,
            active_calls=len(self._calls),
        )

    @ray.method(concurrency_group=CONTROL)
    async def ready(self) -> WorkerStatus:
        """Return once the worker can take calls."""
        return self._status()

    @ray.method(concurrency_group=CONTROL)
    async def status(self) -> WorkerStatus:
        """Return the worker's identity, node, and its active and abandoned calls."""
        return self._status()

    async def run(self, call: TaskCall) -> AsyncIterator[WireEvent]:
        """Run `call` and stream its wire events, ending with exactly one `WireFinal`.

        Sync and async calls share the `hosts_per_worker` places. A task failure is reported
        in the `WireFinal`; `run` itself does not raise for it. An Operation whose task the
        worker does not have ends with a `WireFinal` holding `OperationTaskNotOnWorkerError`.
        An abandoned call ends without a `WireFinal`.
        """
        active = ActiveCall(call.call_id, call.host.name, asyncio.get_running_loop(), call.asynchronous)
        self._calls[call.call_id] = active
        try:
            async with self._admission, self._held_slot(call) as slot:
                try:
                    if active.abandoned:
                        return
                    await self._refresh(slot, call)
                    location = self._location(call)
                    fn = _task_function(call)
                    if isinstance(fn, OperationTaskNotOnWorkerError):
                        yield WireFinal(wire_results(_failed_results(call, fn, str(fn)), call.host.name), location)
                        return
                    events = (
                        self._run_async(call, active, slot, fn, location)
                        if call.asynchronous
                        else self._run_sync(call, active, slot, fn, location)
                    )
                    async for event in events:
                        if isinstance(event, WireFinal) and event.data is not None:
                            # The driver applies the data; its next call says so in `replaces`.
                            slot.fingerprint, slot.replaced = None, call.fingerprint
                        yield event
                finally:
                    if active.counted:
                        # Before the slot's lock is released: a call that waits for it then takes a new slot.
                        self._drop_slot(active.host, slot)
        finally:
            self._calls.pop(call.call_id, None)

    @ray.method(concurrency_group=CONTROL)
    async def cancel(self, call_id: str) -> None:
        """Cancel the call `call_id`: a sync task stops at its next checkpoint, an async task at the call it awaits.

        The call still ends with its `WireFinal`. An unknown or finished `call_id` has no effect.
        """
        active = self._calls.get(call_id)
        if active is not None:
            active.cancel()

    @ray.method(concurrency_group=CONTROL)
    async def abandon(self, call_id: str) -> None:
        """Give up the sync call `call_id`, whose host passed its deadline on the driver (research R7).

        Cancels the call's local run, ends its stream without a `WireFinal` and discards what it
        produces later. When its thread still runs the task, drops the host's slot, so the next
        call of the host opens new sessions, and counts the call in `abandoned_running` until the
        thread returns; the thread then closes that old host's sessions. An unknown or finished
        `call_id` has no effect.
        """
        active = self._calls.get(call_id)
        if active is None or not active.abandon():
            return
        with self._abandoned_lock:
            self._abandoned_running += 1
        if active.slot is not None:
            self._drop_slot(active.host, active.slot)
        logger.info("Host %r: call %s abandoned after its deadline; its slot is dropped", active.host, call_id)

    def _abandoned_call_returned(self, host: Host, loop: asyncio.AbstractEventLoop) -> None:
        """Stop counting an abandoned call whose thread returned, then close its old host's sessions."""
        with self._abandoned_lock:
            self._abandoned_running -= 1
        asyncio.run_coroutine_threadsafe(self._close_sessions(host), loop)

    def _slot(self, call: TaskCall) -> HostSlot:
        """Return the host's slot, created from the call's host the first time."""
        with self._hosts_lock:
            slot = self._hosts.get(call.host.name)
            if slot is None:
                slot = HostSlot(host=call.host, fingerprint=call.fingerprint)
                self._hosts[call.host.name] = slot
            return slot

    def _drop_slot(self, name: str, slot: HostSlot) -> None:
        """Remove `slot` when it is still the slot of the host `name`, so the host's next call opens new sessions."""
        with self._hosts_lock:
            if self._hosts.get(name) is slot:
                del self._hosts[name]

    @asynccontextmanager
    async def _held_slot(self, call: TaskCall) -> AsyncGenerator[HostSlot, None]:
        """Hold the lock of the host's slot for the call.

        A call can wait for the lock while the host's earlier call is abandoned. The slot it waited
        for is then dropped, with sessions that the abandoned call still uses: the call takes a new slot.
        """
        while True:
            slot = self._slot(call)
            async with slot.lock:
                with self._hosts_lock:
                    current = self._hosts.get(call.host.name) is slot
                if current:
                    yield slot
                    return

    async def _refresh(self, slot: HostSlot, call: TaskCall) -> None:
        """Keep the slot's host, and its open sessions, when the call's inventory data is unchanged.

        When the fingerprint differs, close the sessions of the kept host and keep the call's
        host instead (research R5). The caller holds the slot's lock, so no call uses the old
        sessions while they close.
        """
        if slot.fingerprint == call.fingerprint:
            return
        if slot.fingerprint is None and call.replaces is not None and call.replaces == slot.replaced:
            # The last call changed `host.data` here and the driver applied the same change.
            slot.fingerprint, slot.replaced = call.fingerprint, None
            return
        old = slot.host
        slot.host = call.host
        slot.fingerprint, slot.replaced = call.fingerprint, None
        logger.info("Host %r: inventory data changed, closing its old sessions", old.name)
        await self._close_sessions(old)

    async def _close_sessions(self, host: Host) -> None:
        """Close every session of `host`, sync sessions on a worker thread, then async ones on the loop.

        A failure is logged: one host's sessions failing to close must not fail the call or
        keep other sessions open.
        """
        loop = asyncio.get_running_loop()
        try:
            # Sync plugins may block, so they close on a thread. Sessions bound to asyncio mode
            # make `close_connections` raise after it tried every session; they close next.
            await loop.run_in_executor(self._executor, host.close_connections)
        except Exception:  # retried below for asyncio sessions, logged otherwise
            logger.debug("Host %r: some sessions did not close on a thread", host.name, exc_info=True)
        try:
            await host.aclose_connections()
        except Exception:  # one host's failure must not keep the others open
            logger.exception("Host %r: closing its sessions failed", host.name)

    @staticmethod
    def _final(
        call: TaskCall, results: MultiResult, host: Host, before: str | None, location: RunLocation
    ) -> WireFinal | None:
        """Return the call's `WireFinal`; when it cannot be built from `results`, one holding the error.

        Returns `None` when neither can be built: the caller then ends the stream without a
        `WireFinal`, and the driver fails the host.
        """
        try:
            return WireFinal(wire_results(results, host.name), location, _changed_data(host, before))
        except Exception as error:  # the results cannot be sent; the host fails with the reason
            logger.exception("Host %r: the results of the call cannot be sent to the driver", host.name)
            failed = _failed_results(call, error, traceback.format_exc())
        try:
            return WireFinal(wire_results(failed, host.name), location)
        except Exception:  # nothing left to send; the driver reports the missing final result
            logger.exception("Host %r: the failure of the call cannot be sent to the driver", host.name)
            return None

    def _location(self, call: TaskCall) -> RunLocation:
        return RunLocation(node_id=self._node_id, node_name=self._node_name, site=call.site, worker_id=self._worker_id)

    def _prepare(self, call: TaskCall, slot: HostSlot, fn: Callable[..., Any], emit: Emit) -> tuple[Task, RunContext]:
        """Return the worker-side task of `call` and the local run, without deadlines, that runs it."""
        host = slot.host
        processors = Processors([_EventForwarder(emit)])
        params = call.params if call.operation is None else {"params": call.operation.input}
        task = Task(
            fn,
            _local_nornir(host, call, processors),
            call.global_dry_run,
            processors,
            name=call.name,
            severity_level=call.severity_level,
            **params,
        )
        return task, RunContext(task, [host])

    @staticmethod
    async def _stream(events: asyncio.Queue[WireEvent | None]) -> AsyncIterator[WireEvent]:
        """Yield the events of a call until its `WireFinal`, or until the call is abandoned (`None`)."""
        while True:
            event = await events.get()
            if event is None:
                return
            yield event
            if isinstance(event, WireFinal):
                return

    async def _run_sync(
        self, call: TaskCall, active: ActiveCall, slot: HostSlot, fn: Callable[..., Any], location: RunLocation
    ) -> AsyncIterator[WireEvent]:
        """Run a sync call on one of the worker's threads."""
        loop = asyncio.get_running_loop()
        events: asyncio.Queue[WireEvent | None] = asyncio.Queue()
        emit = active.emit_to(events)
        task, run = self._prepare(call, slot, fn, emit)
        host = slot.host
        active.attach(run, slot, events)

        def end() -> None:
            loop.call_soon_threadsafe(events.put_nowait, None)

        def work() -> None:
            try:
                active.start()
                before = _data_digest(host)
                try:
                    results = run.start_host(task.copy(), host)
                except BaseException as error:
                    results = _failed_results(call, error, traceback.format_exc())
                if active.finish():
                    self._abandoned_call_returned(host, loop)
                    return
                final = self._final(call, results, host, before, location)
            except BaseException:
                logger.exception("Host %r: the call failed on the worker", host.name)
                end()
                raise
            if final is None:
                end()
            else:
                emit(final)

        self._executor.submit(work).add_done_callback(_log_failure)
        async for event in self._stream(events):
            yield event

    async def _run_async(
        self, call: TaskCall, active: ActiveCall, slot: HostSlot, fn: Callable[..., Any], location: RunLocation
    ) -> AsyncIterator[WireEvent]:
        """Run an async call on the worker's event loop."""
        events: asyncio.Queue[WireEvent | None] = asyncio.Queue()
        # Processors may be called from a thread the task started, not only from the loop.
        emit = active.emit_to(events)
        task, run = self._prepare(call, slot, fn, emit)
        host = slot.host
        active.attach(run, slot, events)

        async def work() -> None:
            try:
                active.start()
                before = _data_digest(host)
                try:
                    results = await run.astart_host(task.copy(), host)
                except asyncio.CancelledError:
                    raise
                except BaseException as error:
                    results = _failed_results(call, error, traceback.format_exc())
                active.finish()
                final = self._final(call, results, host, before, location)
            except BaseException as error:
                # Cancelled or failed outside the task: end the stream, so `run` returns.
                if not isinstance(error, asyncio.CancelledError):
                    logger.exception("Host %r: the call failed on the worker", host.name)
                events.put_nowait(None)
                raise
            if final is None:
                events.put_nowait(None)
            else:
                emit(final)

        job = asyncio.ensure_future(work())
        with active.lock:
            active.job = job
        try:
            async for event in self._stream(events):
                yield event
        finally:
            if not job.done():
                job.cancel()

    @ray.method(concurrency_group=CONTROL)
    async def close(self) -> None:
        """Close the sessions of every kept host and forget the hosts."""
        with self._hosts_lock:
            slots = list(self._hosts.values())
            self._hosts.clear()
        for slot in slots:
            await self._close_sessions(slot.host)
