"""`RayRunner`: the Nornir runner plugin named `ray` (contracts/public-api.md "`RayRunner`").

The runner hands a `RemoteTask` to Nornir's own `ThreadedRunner` (sync runs) or
`AsyncioRunner` (async runs), so Nornir records the results, fires the top-level processor
events, and applies cancellation and deadlines as with the built-in runners; the `RemoteTask`
runs each host's task on the worker that serves the host (research R1).

Creating a runner only checks the options given in code. The first run merges them with the
Nornir configuration, connects to Ray and takes the worker pool shared by the runners with the
same pool settings; every run fills the empty worker slots before any host starts.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Callable, Iterator
from typing import Any

from nornir.core.inventory import Host
from nornir.core.plugins.runners import CancellationDepth
from nornir.core.run import RunContext, RunOptions
from nornir.core.task import AggregatedResult, Task
from nornir.plugins.runners import AsyncioRunner, ThreadedRunner

from nornir_ray import cluster
from nornir_ray._nornir_adapter import RemoteTask, built_from_configuration, check_sendable
from nornir_ray.errors import NoWorkerNodeError
from nornir_ray.pool import WorkerPool
from nornir_ray.relay import RunDispatcher
from nornir_ray.settings import Role, RunnerSettings, check_role_address, merge_settings, validate_options

logger = logging.getLogger(__name__)

#: The name of the runner in the Nornir configuration (`runner.plugin`).
PLUGIN_NAME = "ray"


class RayRunner:
    """Runs each host's Nornir task on a Ray cluster.

    Arguments:
        address: address of the Ray cluster, `host:port`; without it, role `both` uses or starts
            a local Ray
        role: `both`, `server` or `worker`; `both` without an address, `worker` with one
        workers_per_node: worker processes started on each node
        hosts_per_worker: hosts one worker runs at once
        max_abandoned_calls: abandoned sync calls a worker may hold before it is replaced
        per_host_timeout: seconds each host may run
        timeout: seconds the whole run may take
        connect_timeout: seconds to connect to the cluster in roles `server` and `worker`
        worker_start_timeout: seconds to wait for a new worker to start
        site_key: inventory data key that holds a host's site, in place of `ray.site`

    Raises:
        RunnerSettingsError: an option is unknown or has an invalid value

    """

    cancellation_depth: CancellationDepth = "checkpoint"
    supports_background = True

    def __init__(
        self,
        address: str | None = None,
        role: Role | None = None,
        workers_per_node: int | None = None,
        hosts_per_worker: int | None = None,
        max_abandoned_calls: int | None = None,
        per_host_timeout: float | None = None,
        timeout: float | None = None,
        connect_timeout: float | None = None,
        worker_start_timeout: float | None = None,
        site_key: str | None = None,
        **unknown: Any,
    ) -> None:
        given = {
            "address": address,
            "role": role,
            "workers_per_node": workers_per_node,
            "hosts_per_worker": hosts_per_worker,
            "max_abandoned_calls": max_abandoned_calls,
            "per_host_timeout": per_host_timeout,
            "timeout": timeout,
            "connect_timeout": connect_timeout,
            "worker_start_timeout": worker_start_timeout,
            "site_key": site_key,
            **unknown,
        }
        # Built by `InitNornir`, the runner receives `runner.options`: they belong to the
        # configuration layer, and errors name `config` (research R10).
        self._from_configuration = built_from_configuration()
        self._options = validate_options(given, "config" if self._from_configuration else "code")
        self.run_options = RunOptions(self._options.get("per_host_timeout"), self._options.get("timeout"))
        self._lock = threading.Lock()
        self._settings: RunnerSettings | None = None
        self._pool: WorkerPool | None = None
        self._connected = False
        self._closed = False

    @property
    def options(self) -> dict[str, Any]:
        """The options the runner was created with, without those left unset."""
        return dict(self._options)

    @property
    def settings(self) -> RunnerSettings | None:
        """The merged settings, known from the first run on; `None` before it."""
        return self._settings

    @property
    def worker_ids(self) -> tuple[str, ...]:
        """The identities of the live workers of this runner's pool; empty before the first run."""
        return () if self._pool is None else self._pool.worker_ids

    def run(self, task: Task, hosts: list[Host]) -> AggregatedResult:
        """Run `task` for each host on the Ray workers and return the results by host name."""
        run = RunContext(task, hosts, self.run_options)
        for _ in self.execute(task, hosts, run):
            pass
        return run.aggregated()

    def execute(self, task: Task, hosts: list[Host], run: RunContext) -> Iterator[None]:
        """Run the hosts on the Ray workers through Nornir's `ThreadedRunner` until each is recorded."""
        if not hosts:
            return
        dispatcher = self._start_run(task, hosts)
        remote = RemoteTask(task, dispatcher)
        try:
            run.add_cancel_callback(dispatcher.cancel)
            yield from ThreadedRunner(num_workers=dispatcher.placement.total_slots).execute(remote, hosts, run)
        except BaseException:
            # Interrupted (Ctrl-C, exit) or failed outside the hosts: release the relay threads.
            dispatcher.stop()
            raise
        finally:
            dispatcher.finish()

    async def arun(self, task: Task, hosts: list[Host]) -> AggregatedResult:
        """Run the async `task` for each host on the Ray workers and return the results by host name."""
        run = RunContext(task, hosts, self.run_options)
        await self.aexecute(task, hosts, run)
        return run.aggregated()

    async def aexecute(self, task: Task, hosts: list[Host], run: RunContext) -> None:
        """Run the hosts on the Ray workers through Nornir's `AsyncioRunner` until each is recorded.

        The first-run setup (connecting, starting workers) blocks, so it runs in a thread and
        the caller's event loop keeps running. When the run is cancelled during that setup, the
        thread still places the hosts; the placement is released when the thread returns, so
        the pool can retire those workers later.
        """
        if not hosts:
            return
        handoff = _StartHandoff()
        try:
            dispatcher = await asyncio.to_thread(handoff.start, self._start_run, task, hosts)
        except asyncio.CancelledError:
            handoff.give_up()
            raise
        remote = RemoteTask(task, dispatcher)
        try:
            run.add_cancel_callback(dispatcher.cancel)
            await AsyncioRunner(num_workers=dispatcher.placement.total_slots).aexecute(remote, hosts, run)
        except BaseException:
            dispatcher.stop()
            raise
        finally:
            dispatcher.finish()

    def _start_run(self, task: Task, hosts: list[Host]) -> RunDispatcher:
        """Check the task can be sent, connect at the first run, fill the pool and place the hosts.

        Raises:
            TaskNotSerializableError: the task function or its parameters cannot be serialized;
                no worker starts and no host runs

        """
        check_sendable(task)
        with self._lock:
            if self._closed:
                msg = "this RayRunner is closed"
                raise RuntimeError(msg)
            settings = self._settings
            if settings is None:
                if self._from_configuration:
                    settings = merge_settings({}, self._options)
                else:
                    settings = merge_settings(self._options, self._configured_options(task))
                check_role_address(settings)
                self._settings = settings
            if not self._connected:
                cluster.acquire(settings)
                self._connected = True
            pool = self._pool
            if pool is None:
                pool = self._pool = cluster.acquire_pool(settings)
            nodes = cluster.worker_nodes(settings.role)
            if not nodes:
                raise NoWorkerNodeError(settings.role, settings.address)
            pool.fill(nodes)
            if not pool.worker_ids:
                raise NoWorkerNodeError(settings.role, settings.address)
            placement = pool.place(host.name for host in hosts)
        return RunDispatcher(placement, settings.site_key, pool.mark_dead, pool.release, data_changes=pool.data_changes)

    @staticmethod
    def _configured_options(task: Task) -> dict[str, Any]:
        """Return `runner.options` of the Nornir configuration when it selects this runner."""
        runner_config = task.nornir.config.runner
        if runner_config.plugin != PLUGIN_NAME:
            return {}
        return dict(runner_config.options or {})

    def close(self) -> None:
        """Release the runner's worker pool, and stop Ray if the runners started it.

        The pool is shared by the runners of the process with the same pool settings; its
        workers' sessions are closed and the workers killed when its last runner closes.
        Ray started by the runners stops when the last open runner of the process closes. Ray
        that was running before the first run is never stopped. Calling `close()` again does
        nothing.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
            pool, self._pool = self._pool, None
            connected, self._connected = self._connected, False
        try:
            if pool is not None:
                cluster.release_pool(pool)
        finally:
            if connected:
                cluster.release()


class _StartHandoff:
    """Hands the dispatcher from the setup thread of an async run to the run, or releases it.

    The run calls `give_up` when it is cancelled during the setup. Whichever of `start` and
    `give_up` comes second releases the placement, so it is released exactly once, also when
    the event loop is already closed when the setup ends.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._dispatcher: RunDispatcher | None = None
        self._given_up = False

    def start(
        self, start_run: Callable[[Task, list[Host]], RunDispatcher], task: Task, hosts: list[Host]
    ) -> RunDispatcher:
        dispatcher = start_run(task, hosts)
        with self._lock:
            self._dispatcher = dispatcher
            given_up = self._given_up
        if given_up:
            dispatcher.finish()
        return dispatcher

    def give_up(self) -> None:
        with self._lock:
            self._given_up = True
            dispatcher = self._dispatcher
        if dispatcher is not None:
            dispatcher.finish()
