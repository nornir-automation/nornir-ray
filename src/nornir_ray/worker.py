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
"""

from __future__ import annotations

import asyncio
import logging
import traceback
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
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
    TaskCall,
    WireEvent,
    WireFinal,
    WirePartial,
    WireSubtaskCompleted,
    WireSubtaskStarted,
    task_qualname,
    wire_results,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

CONTROL = "control"
#: Threads of the `control` concurrency group. Ray accepts concurrency groups only in the
#: `ray.remote` decorator, not in `.options()`.
CONTROL_CONCURRENCY = 16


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
    """A host kept by the worker, with its open sessions (data-model.md `HostSlot`)."""

    host: Host
    fingerprint: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass
class ActiveCall:
    """A call in progress on the worker."""

    call_id: str
    host: str
    run: RunContext


Emit = Callable[[WireEvent], None]


class _EventForwarder:
    """Processor that turns the worker-side events of one call into wire events.

    Nornir calls it from the thread that runs the task. Top-level start and completion
    events are not forwarded: the driver fires them itself (research R12).
    """

    def __init__(self, emit: Emit) -> None:
        self._emit = emit

    def task_started(self, task: Task) -> None:
        pass

    def task_completed(self, task: Task, result: Any) -> None:
        pass

    def task_instance_started(self, task: Task, host: Host) -> None:
        pass

    def task_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        pass

    def subtask_instance_started(self, task: Task, host: Host) -> None:
        self._emit(WireSubtaskStarted(task.name, task.severity_level, _sendable_params(task.params)))

    def subtask_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        self._emit(WireSubtaskCompleted(task.name, wire_results(result, host.name)))

    def task_instance_progress(self, task: Task, host: Host, partial: PartialResult) -> None:
        self._emit(WirePartial(partial.result, partial.progress, partial.name))


def _sendable_params(params: dict[str, Any]) -> dict[str, Any]:
    """Return `params`, or an empty dict when they cannot be serialized (research R12)."""
    try:
        cloudpickle.dumps(params)
    except Exception:  # any failure means the parameters cannot travel
        return {}
    return params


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
        self._calls: dict[str, ActiveCall] = {}
        self._abandoned_running = 0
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
        """
        async with self._admission:
            slot = self._slot(call)
            async with slot.lock:
                await self._refresh(slot, call)
                location = self._location(call)
                fn = _task_function(call)
                if isinstance(fn, OperationTaskNotOnWorkerError):
                    yield WireFinal(wire_results(_failed_results(call, fn, str(fn)), call.host.name), location)
                    return
                events = (
                    self._run_async(call, slot, fn, location)
                    if call.asynchronous
                    else self._run_sync(call, slot, fn, location)
                )
                async for event in events:
                    yield event

    def _slot(self, call: TaskCall) -> HostSlot:
        """Return the host's slot, created from the call's host the first time."""
        slot = self._hosts.get(call.host.name)
        if slot is None:
            slot = HostSlot(host=call.host, fingerprint=call.fingerprint)
            self._hosts[call.host.name] = slot
        return slot

    async def _refresh(self, slot: HostSlot, call: TaskCall) -> None:
        """Keep the slot's host, and its open sessions, when the call's inventory data is unchanged.

        When the fingerprint differs, close the sessions of the kept host and keep the call's
        host instead (research R5). The caller holds the slot's lock, so no call uses the old
        sessions while they close.
        """
        if slot.fingerprint == call.fingerprint:
            return
        old = slot.host
        slot.host = call.host
        slot.fingerprint = call.fingerprint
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

    async def _stream(
        self, call: TaskCall, run: RunContext, events: asyncio.Queue[WireEvent]
    ) -> AsyncIterator[WireEvent]:
        """Yield the events of `call` until its `WireFinal`, keeping the call listed as active."""
        self._calls[call.call_id] = ActiveCall(call.call_id, call.host.name, run)
        try:
            while True:
                event = await events.get()
                yield event
                if isinstance(event, WireFinal):
                    return
        finally:
            self._calls.pop(call.call_id, None)

    async def _run_sync(
        self, call: TaskCall, slot: HostSlot, fn: Callable[..., Any], location: RunLocation
    ) -> AsyncIterator[WireEvent]:
        """Run a sync call on one of the worker's threads."""
        loop = asyncio.get_running_loop()
        events: asyncio.Queue[WireEvent] = asyncio.Queue()

        def emit(event: WireEvent) -> None:
            loop.call_soon_threadsafe(events.put_nowait, event)

        task, run = self._prepare(call, slot, fn, emit)
        host = slot.host

        def work() -> None:
            try:
                results = run.start_host(task.copy(), host)
            except BaseException as error:
                results = _failed_results(call, error, traceback.format_exc())
            emit(WireFinal(wire_results(results, host.name), location))

        stream = self._stream(call, run, events)
        self._executor.submit(work)
        async for event in stream:
            yield event

    async def _run_async(
        self, call: TaskCall, slot: HostSlot, fn: Callable[..., Any], location: RunLocation
    ) -> AsyncIterator[WireEvent]:
        """Run an async call on the worker's event loop."""
        loop = asyncio.get_running_loop()
        events: asyncio.Queue[WireEvent] = asyncio.Queue()

        def emit(event: WireEvent) -> None:
            # Processors may be called from a thread the task started, not only from the loop.
            loop.call_soon_threadsafe(events.put_nowait, event)

        task, run = self._prepare(call, slot, fn, emit)
        host = slot.host

        async def work() -> None:
            try:
                results = await run.astart_host(task.copy(), host)
            except asyncio.CancelledError:
                raise
            except BaseException as error:
                results = _failed_results(call, error, traceback.format_exc())
            emit(WireFinal(wire_results(results, host.name), location))

        stream = self._stream(call, run, events)
        job = asyncio.ensure_future(work())
        try:
            async for event in stream:
                yield event
        finally:
            if not job.done():
                job.cancel()

    @ray.method(concurrency_group=CONTROL)
    async def close(self) -> None:
        """Close the sessions of every kept host and forget the hosts."""
        slots = list(self._hosts.values())
        self._hosts.clear()
        for slot in slots:
            await self._close_sessions(slot.host)
