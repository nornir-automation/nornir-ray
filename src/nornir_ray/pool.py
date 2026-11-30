"""`WorkerPool`: the `TaskWorker` actors of a runner, `workers_per_node` on each node (research R3).

Slots are filled only at the start of a run (`fill`). A worker that does not start within
`worker_start_timeout` leaves its slot empty for that run; the next run tries again. Slots of
nodes that left the cluster are dropped. Nothing is retried or restarted during a run
(FR-016, data-model.md "States").

At the start of each run, a worker whose abandoned calls still running are more than
`max_abandoned_calls` is retired (killed, and its slot filled again), unless a run in progress
in this process uses it: such a worker is retired at a later run (FR-019, research R7).
"""

from __future__ import annotations

import dataclasses
import logging
import threading
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from nornir_ray.assignment import assign
from nornir_ray.wire import TaskCall
from nornir_ray.worker import TaskWorker, WorkerStatus

logger = logging.getLogger(__name__)

#: Seconds to wait for the workers' `status()` at the start of a run, and for a retired
#: worker to close its sessions.
STATUS_TIMEOUT = 5.0


def worker_id(node_id: str, slot: int) -> str:
    """Return the identity of the worker in slot `slot` of node `node_id` (data-model.md `WorkerId`)."""
    return f"{node_id}/{slot}"


class HostDataChanges:
    """The hosts whose last task changed `host.data` on a worker, with their fingerprints before and after.

    The relay records a host when it applied the task's change to the driver's host. The host's
    next call then carries the old fingerprint in `TaskCall.replaces`, so the worker keeps its
    host, which already holds the change, and the host's sessions.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._changes: dict[str, tuple[str, str]] = {}

    def record(self, host_name: str, before: str, after: str) -> None:
        """Record that the call with fingerprint `before` changed the host, whose fingerprint is now `after`."""
        with self._lock:
            self._changes[host_name] = (before, after)

    def replacing(self, call: TaskCall) -> TaskCall:
        """Return `call` with `replaces` set when the host's recorded change is the last change to its data."""
        with self._lock:
            change = self._changes.pop(call.host.name, None)
        if change is None or change[1] != call.fingerprint:
            return call
        return dataclasses.replace(call, replaces=change[0])


@dataclass(frozen=True)
class PoolSettings:
    """The settings a pool is built with."""

    workers_per_node: int
    hosts_per_worker: int
    max_abandoned_calls: int
    worker_start_timeout: float


@dataclass(frozen=True)
class Placement:
    """Where each host of a run goes: its worker's identity and handle."""

    workers: dict[str, Any]
    assignment: dict[str, str]
    total_slots: int

    def worker_for(self, host_name: str) -> Any:
        """Return the handle of the worker that serves `host_name`."""
        return self.workers[self.assignment[host_name]]


class WorkerPool:
    """The live `TaskWorker` actors of one pool, by worker identity."""

    def __init__(self, settings: PoolSettings) -> None:
        self.settings = settings
        self._workers: dict[str, Any] = {}
        # Runners that share the pool may start runs from several threads at once.
        self._lock = threading.RLock()
        # Runs in progress that use each worker, by worker identity. Its own lock: a run that
        # ends must not wait while another run fills the pool.
        self._leases: Counter[str] = Counter()
        self._leases_lock = threading.Lock()
        #: The task changes to `host.data` that the driver applied, shared by the runs of this pool.
        self.data_changes = HostDataChanges()

    @property
    def worker_ids(self) -> tuple[str, ...]:
        """The identities of the live workers, sorted."""
        with self._lock:
            return tuple(sorted(self._workers))

    @property
    def total_slots(self) -> int:
        """Hosts the live workers admit at once."""
        return len(self._workers) * self.settings.hosts_per_worker

    def fill(self, node_ids: Iterable[str]) -> None:
        """Start a worker in each empty slot of `node_ids`, and drop the slots of other nodes.

        Waits up to `worker_start_timeout` for the new workers; a worker that is not ready by
        then is killed and its slot stays empty for this run.
        """
        with self._lock:
            self._fill(node_ids)

    def _fill(self, node_ids: Iterable[str]) -> None:
        self._retire()
        nodes = set(node_ids)
        for identity in [identity for identity in self._workers if identity.rsplit("/", 1)[0] not in nodes]:
            logger.info("Worker %s: its node left the cluster, slot dropped", identity)
            self._kill(self._workers.pop(identity))

        starting: dict[str, Any] = {}
        for node_id in sorted(nodes):
            for slot in range(self.settings.workers_per_node):
                identity = worker_id(node_id, slot)
                if identity not in self._workers:
                    starting[identity] = self._start(identity, node_id)
        if not starting:
            return

        ready_refs = {handle.ready.remote(): identity for identity, handle in starting.items()}
        ready, not_ready = ray.wait(
            list(ready_refs), num_returns=len(ready_refs), timeout=self.settings.worker_start_timeout
        )
        for ref in ready:
            identity = ready_refs[ref]
            try:
                ray.get(ref)
            except Exception:  # a worker that failed to start leaves its slot empty for this run
                logger.exception("Worker %s failed to start; its slot stays empty for this run", identity)
                self._kill(starting[identity])
                continue
            self._workers[identity] = starting[identity]
        for ref in not_ready:
            identity = ready_refs[ref]
            logger.warning(
                "Worker %s did not start within %s seconds; its slot stays empty for this run",
                identity,
                self.settings.worker_start_timeout,
            )
            self._kill(starting[identity])

    def _start(self, identity: str, node_id: str) -> Any:
        # The `control` concurrency group is set on the `TaskWorker` class: Ray refuses
        # `concurrency_groups` in `.options()`.
        return TaskWorker.options(
            num_cpus=0,
            max_restarts=0,
            max_task_retries=0,
            scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False),
        ).remote(identity, self.settings.hosts_per_worker, self.settings.max_abandoned_calls)

    def _retire(self) -> None:
        """Kill each worker with too many abandoned calls still running, unless a run in progress uses it.

        Its slot is then empty, so `_fill` starts a new worker in it. A worker that does not
        answer `status()` in time is kept.
        """
        with self._leases_lock:
            idle = {identity: handle for identity, handle in self._workers.items() if not self._leases[identity]}
        for identity, status in self._statuses(idle).items():
            if status.abandoned_running <= self.settings.max_abandoned_calls:
                continue
            handle = self._workers.pop(identity)
            logger.warning(
                "Worker %s has %d abandoned calls still running (limit %d); replacing it",
                identity,
                status.abandoned_running,
                self.settings.max_abandoned_calls,
            )
            try:
                ray.wait([handle.close.remote()], timeout=STATUS_TIMEOUT)
            except Exception:  # the sessions of a worker being replaced may fail to close
                logger.debug("Worker %s: closing its sessions failed", identity, exc_info=True)
            self._kill(handle)

    @staticmethod
    def _statuses(workers: dict[str, Any]) -> dict[str, WorkerStatus]:
        """Return the `status()` of each worker in `workers` that answers within `STATUS_TIMEOUT`."""
        if not workers:
            return {}
        refs = {handle.status.remote(): identity for identity, handle in workers.items()}
        ready, _ = ray.wait(list(refs), num_returns=len(refs), timeout=STATUS_TIMEOUT)
        statuses: dict[str, WorkerStatus] = {}
        for ref in ready:
            try:
                statuses[refs[ref]] = ray.get(ref)
            except Exception:  # a dead worker: its calls report its death
                logger.debug("Worker %s did not report its status", refs[ref], exc_info=True)
        return statuses

    def statuses(self) -> dict[str, WorkerStatus]:
        """Return the `status()` of each live worker that answers within `STATUS_TIMEOUT`, by identity."""
        with self._lock:
            workers = dict(self._workers)
        return self._statuses(workers)

    def place(self, host_names: Iterable[str]) -> Placement:
        """Return the worker of each host, by rendezvous hashing over the live workers.

        Every worker of the placement is leased to the run until `release(placement)`, so it
        is not retired while the run is in progress.
        """
        with self._lock:
            placement = Placement(
                workers=dict(self._workers),
                assignment=assign(host_names, self._workers),
                total_slots=self.total_slots,
            )
            with self._leases_lock:
                self._leases.update(placement.workers.keys())
            return placement

    def release(self, placement: Placement) -> None:
        """End the lease that `place` took for the run of `placement`."""
        with self._leases_lock:
            self._leases.subtract(placement.workers.keys())
            for identity in [identity for identity, count in self._leases.items() if count <= 0]:
                del self._leases[identity]

    def mark_dead(self, identity: str, handle: Any) -> None:
        """Empty the slot of the worker `handle`, which died during a call.

        The slot is filled again only at the start of a later run (`fill`). When the slot
        already holds another worker, started by a run that began after the death, it is kept.
        """
        with self._lock:
            if self._workers.get(identity) is not handle:
                return
            del self._workers[identity]
        logger.warning("Worker %s died; its slot stays empty until the next run", identity)
        self._kill(handle)

    def close(self) -> None:
        """Close the sessions every worker keeps, then kill the workers."""
        with self._lock:
            workers = list(self._workers.items())
            self._workers.clear()
        closing = {handle.close.remote(): identity for identity, handle in workers}
        if closing:
            _, not_closed = ray.wait(
                list(closing), num_returns=len(closing), timeout=self.settings.worker_start_timeout
            )
            for ref in not_closed:
                logger.warning("Worker %s did not close its sessions in time", closing[ref])
        for _, handle in workers:
            self._kill(handle)

    @staticmethod
    def _kill(handle: Any) -> None:
        try:
            ray.kill(handle, no_restart=True)
        except Exception:  # the worker may already be gone
            logger.debug("Killing a worker failed", exc_info=True)
