"""Connection to Ray, Ray ownership and the nodes that run workers (research R9).

Role `both`: when Ray is already initialized in the process, the runner uses it and never
stops it (FR-011). Otherwise it starts a local Ray, records that it owns it, and stops it when
the last open runner that uses it closes, or when the process exits.

The state is process-wide: every `RayRunner` of the process shares one Ray connection, and
runners with the same pool settings share one `WorkerPool`, so host sessions survive a new
runner or a new `Nornir` object (research R15).
"""

from __future__ import annotations

import atexit
import logging
import os
import threading
from typing import Any

import ray

from nornir_ray.pool import PoolSettings, WorkerPool
from nornir_ray.settings import RunnerSettings

logger = logging.getLogger(__name__)

#: Under `uv run`, Ray would otherwise build a uv environment for each worker; with `0`,
#: workers use the driver's environment (research R9).
UV_RUNTIME_ENV_VARIABLE = "RAY_ENABLE_UV_RUN_RUNTIME_ENV"


class _RayUse:
    """Who uses Ray in this process, and whether the runners started it."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.users = 0
        self.owned = False
        self.exit_hook = False


_use = _RayUse()


def acquire(settings: RunnerSettings) -> None:
    """Connect to Ray for one runner, and count the runner as a user until `release`.

    Raises `NotImplementedError` for roles `server` and `worker`, which come with the
    production cluster support (spec story 4).
    """
    if settings.role != "both":
        msg = f"role {settings.role!r} is not supported yet; only role 'both' is"
        raise NotImplementedError(msg)
    with _use.lock:
        if not ray.is_initialized():
            os.environ.setdefault(UV_RUNTIME_ENV_VARIABLE, "0")
            ray.init(address="local", include_dashboard=False)
            _use.owned = True
            if not _use.exit_hook:
                atexit.register(_shutdown_owned)
                _use.exit_hook = True
            logger.info("Started a local Ray, stopped when the last runner closes or at exit")
        _use.users += 1


def release() -> None:
    """Stop counting one runner as a user; stop Ray when the runners started it and none is left."""
    with _use.lock:
        _use.users = max(_use.users - 1, 0)
        if _use.users == 0 and _use.owned:
            _use.owned = False
            if ray.is_initialized():
                ray.shutdown()
                logger.info("Stopped the local Ray started by the runner")


def _shutdown_owned() -> None:
    with _use.lock:
        if _use.owned and ray.is_initialized():
            ray.shutdown()
        _use.owned = False


def owns_ray() -> bool:
    """Return whether the runners of this process started the Ray they use."""
    with _use.lock:
        return _use.owned


PoolKey = tuple[int, int, int]


class _Pools:
    """The worker pools of the process, by pool settings, with the number of runners using each."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.pools: dict[PoolKey, WorkerPool] = {}
        self.users: dict[PoolKey, int] = {}


_pools = _Pools()


def _pool_key(settings: RunnerSettings) -> PoolKey:
    return (settings.workers_per_node, settings.hosts_per_worker, settings.max_abandoned_calls)


def acquire_pool(settings: RunnerSettings) -> WorkerPool:
    """Return the pool shared by the runners with the same pool settings, and count one more user.

    The pool settings are `workers_per_node`, `hosts_per_worker` and `max_abandoned_calls`. A
    pool created here takes `worker_start_timeout` from the first runner that uses it.
    """
    key = _pool_key(settings)
    with _pools.lock:
        pool = _pools.pools.get(key)
        if pool is None:
            pool = WorkerPool(
                PoolSettings(
                    workers_per_node=settings.workers_per_node,
                    hosts_per_worker=settings.hosts_per_worker,
                    max_abandoned_calls=settings.max_abandoned_calls,
                    worker_start_timeout=settings.worker_start_timeout,
                )
            )
            _pools.pools[key] = pool
            _pools.users[key] = 0
        _pools.users[key] += 1
        return pool


def release_pool(pool: WorkerPool) -> None:
    """Stop counting one user of `pool`; close its workers' sessions and kill them when none is left."""
    with _pools.lock:
        key = next((key for key, known in _pools.pools.items() if known is pool), None)
        if key is None:
            return
        _pools.users[key] -= 1
        if _pools.users[key] > 0:
            return
        del _pools.pools[key]
        del _pools.users[key]
    pool.close()


def worker_nodes() -> list[str]:
    """Return the IDs of the live nodes that can run workers: those with `CPU > 0`."""
    nodes: list[dict[str, Any]] = ray.nodes()
    return sorted(node["NodeID"] for node in nodes if node.get("Alive") and node.get("Resources", {}).get("CPU", 0) > 0)
