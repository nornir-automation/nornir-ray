"""`WorkerPool`: the `TaskWorker` actors of a runner, `workers_per_node` on each node (research R3).

Slots are filled only at the start of a run (`fill`). A worker that does not start within
`worker_start_timeout` leaves its slot empty for that run; the next run tries again. Slots of
nodes that left the cluster are dropped. Nothing is retried or restarted during a run
(FR-016, data-model.md "States").
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from nornir_ray.assignment import assign
from nornir_ray.worker import TaskWorker

logger = logging.getLogger(__name__)


def worker_id(node_id: str, slot: int) -> str:
    """Return the identity of the worker in slot `slot` of node `node_id` (data-model.md `WorkerId`)."""
    return f"{node_id}/{slot}"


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

    def place(self, host_names: Iterable[str]) -> Placement:
        """Return the worker of each host, by rendezvous hashing over the live workers."""
        with self._lock:
            return Placement(
                workers=dict(self._workers),
                assignment=assign(host_names, self._workers),
                total_slots=self.total_slots,
            )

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
