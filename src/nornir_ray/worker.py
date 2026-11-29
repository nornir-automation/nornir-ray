"""`TaskWorker`: the Ray actor that runs hosts' tasks on a node (research R3).

One worker serves many hosts. It keeps a `HostSlot` per host, so a host's sessions stay open
between calls, and runs each call through a worker-local Nornir `RunContext` without
deadlines: the driver applies the deadlines. What a call reports while it runs (partial
results, subtask events) and its final results are streamed back as wire events
(contracts/worker-protocol.md).

This module covers the sync path. Methods of the `control` concurrency group run on their
own event loop, so they answer while `run` calls are busy.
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
from nornir.core.inventory import Groups, Host, Hosts, Inventory
from nornir.core.plugins.connections import CapabilityConnectionPluginRegister, ConnectionPluginRegister
from nornir.core.processor import Processors
from nornir.core.run import RunContext
from nornir.core.task import MultiResult, PartialResult, Result, Task
from ray import cloudpickle
from ray.actor import ActorClass

from nornir_ray.results import RunLocation
from nornir_ray.wire import (
    TaskCall,
    WireEvent,
    WireFinal,
    WirePartial,
    WireSubtaskCompleted,
    WireSubtaskStarted,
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


def _not_supported(task: Task) -> Result:
    msg = "this version of the worker runs sync tasks only"
    raise NotImplementedError(msg)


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
        # The worker runs tasks outside `InitNornir`, which registers these on the driver.
        ConnectionPluginRegister.auto_register()
        CapabilityConnectionPluginRegister.auto_register()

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

        A task failure is reported in the `WireFinal`; `run` itself does not raise for it.
        """
        async with self._admission:
            slot = self._slot(call)
            async with slot.lock:
                async for event in self._run_sync(call, slot):
                    yield event

    def _slot(self, call: TaskCall) -> HostSlot:
        """Return the host's slot, created from the call's host the first time."""
        slot = self._hosts.get(call.host.name)
        if slot is None:
            slot = HostSlot(host=call.host, fingerprint=call.fingerprint)
            self._hosts[call.host.name] = slot
        return slot

    async def _run_sync(self, call: TaskCall, slot: HostSlot) -> AsyncIterator[WireEvent]:
        loop = asyncio.get_running_loop()
        events: asyncio.Queue[WireEvent] = asyncio.Queue()

        def emit(event: WireEvent) -> None:
            loop.call_soon_threadsafe(events.put_nowait, event)

        host = slot.host
        processors = Processors([_EventForwarder(emit)])
        fn = call.fn if call.fn is not None and not call.asynchronous and call.operation is None else _not_supported
        task = Task(
            fn,
            _local_nornir(host, call, processors),
            call.global_dry_run,
            processors,
            name=call.name,
            severity_level=call.severity_level,
            **call.params,
        )
        run = RunContext(task, [host])
        location = RunLocation(
            node_id=self._node_id, node_name=self._node_name, site=call.site, worker_id=self._worker_id
        )

        def work() -> None:
            try:
                results = run.start_host(task.copy(), host)
            except BaseException as error:
                failed = Result(host, result=traceback.format_exc(), failed=True, exception=error)
                failed.name = call.name
                failed.severity_level = logging.ERROR
                results = MultiResult(call.name)
                results.append(failed)
            emit(WireFinal(wire_results(results, host.name), location))

        self._calls[call.call_id] = ActiveCall(call.call_id, host.name, run)
        try:
            self._executor.submit(work)
            while True:
                event = await events.get()
                yield event
                if isinstance(event, WireFinal):
                    return
        finally:
            self._calls.pop(call.call_id, None)

    @ray.method(concurrency_group=CONTROL)
    async def close(self) -> None:
        """Close the sessions of every kept host and forget the hosts."""
        slots = list(self._hosts.values())
        self._hosts.clear()
        loop = asyncio.get_running_loop()
        for slot in slots:
            try:
                await loop.run_in_executor(self._executor, slot.host.close_connections)
            except Exception:  # one host's failure must not keep the others open
                logger.exception("Host %r: closing its sessions failed", slot.host.name)
