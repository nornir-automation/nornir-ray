"""Connection to Ray, Ray ownership and the nodes that run workers (research R9).

Role `both`: when Ray is already initialized in the process, the runner uses it and never
stops it (FR-011). Otherwise it starts a local Ray, records that it owns it, and stops it when
the last open runner that uses it closes, or when the process exits.

Ray's processes receive `SIGKILL` when the thread that started them ends (Ray sets
`PR_SET_PDEATHSIG` on Linux). A first run outside the main thread, such as the first async run
(started through `asyncio.to_thread`) or a run from `nr.submit`, therefore starts the local Ray
from `_LocalRayKeeper`, a daemon thread that lives until the runners stop that Ray.

Roles `server` and `worker`: when Ray is already initialized in the process with the configured
address, the runner uses it; with another address, the run fails with `RunnerSettingsError`.
Otherwise the runner checks that the address accepts TCP connections, then connects with
`ray.init(address=...)`, both within `connect_timeout`. Any failure raises
`RayClusterUnreachableError` naming the address; the runner never falls back to a local Ray
(principle IV, FR-010). The runner disconnects from the cluster when its last open runner
closes; it never stops the cluster.

The state is process-wide: every `RayRunner` of the process shares one Ray connection, and
runners with the same pool settings share one `WorkerPool`, so host sessions survive a new
runner or a new `Nornir` object (research R15).
"""

from __future__ import annotations

import atexit
import logging
import os
import socket
import threading
import time
from typing import Any

import ray

from nornir_ray.errors import NOT_A_NODE_REASON, RayClusterUnreachableError, RunnerSettingsError
from nornir_ray.pool import PoolSettings, WorkerPool
from nornir_ray.settings import RunnerSettings

logger = logging.getLogger(__name__)

#: Under `uv run`, Ray would otherwise build a uv environment for each worker; with `0`,
#: workers use the driver's environment (research R9).
UV_RUNTIME_ENV_VARIABLE = "RAY_ENABLE_UV_RUN_RUNTIME_ENV"


#: Text of the error `ray.init(address=...)` raises when no Ray node runs on this machine.
_NO_LOCAL_NODE_MARKER = "trying to resolve node to connect to"


class _RayUse:
    """Who uses Ray in this process, and whether the runners started it or connected to it."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.users = 0
        self.owned = False
        self.exit_hook = False
        self.keeper: _LocalRayKeeper | None = None


class _LocalRayKeeper(threading.Thread):
    """Starts the local Ray, then stays alive so Ray's processes keep running until `stop`."""

    def __init__(self) -> None:
        super().__init__(name="nornir-ray-local", daemon=True)
        self.error: BaseException | None = None
        self._ray_started = threading.Event()
        self._release = threading.Event()

    def run(self) -> None:
        try:
            ray.init(address="local", include_dashboard=False)
        except BaseException as error:  # reported to the thread that waits in `start_ray`
            self.error = error
            self._ray_started.set()
            return
        self._ray_started.set()
        self._release.wait()

    def start_ray(self) -> None:
        """Start the thread and wait until Ray started; raise what `ray.init` raised."""
        self.start()
        self._ray_started.wait()
        if self.error is not None:
            raise self.error

    def stop(self) -> None:
        """Let the thread end; call after `ray.shutdown()`."""
        self._release.set()


_use = _RayUse()


def acquire(settings: RunnerSettings) -> None:
    """Connect to Ray for one runner, and count the runner as a user until `release`.

    Raises:
        RunnerSettingsError: role `server` or `worker`, and Ray is already initialized in the
            process with another address
        RayClusterUnreachableError: role `server` or `worker`, and the cluster cannot be reached

    """
    with _use.lock:
        if settings.role == "both":
            _use_or_start_local()
        else:
            _use_or_connect(settings)
        _use.users += 1


def _use_or_start_local() -> None:
    if ray.is_initialized():
        return
    os.environ.setdefault(UV_RUNTIME_ENV_VARIABLE, "0")
    if threading.current_thread() is threading.main_thread():
        ray.init(address="local", include_dashboard=False)
    else:
        keeper = _LocalRayKeeper()
        keeper.start_ray()
        _use.keeper = keeper
    _own()
    logger.info("Started a local Ray, stopped when the last runner closes or at exit")


def _use_or_connect(settings: RunnerSettings) -> None:
    address = settings.address
    if address is None:  # `check_role_address` runs before; kept for the type checker
        msg = f"role {settings.role!r} requires an address"
        raise RunnerSettingsError("address", None, settings.sources["address"], msg)
    if ray.is_initialized():
        current = ray.get_runtime_context().gcs_address
        if not same_address(address, current):
            raise RunnerSettingsError(
                "address",
                address,
                settings.sources["address"],
                f"Ray is already initialized in this process with address {current}; "
                "use that address, or call ray.shutdown() before the first run",
            )
        return
    connect(address, settings.connect_timeout)
    _own()
    logger.info("Connected to the Ray cluster at %s in role %r", address, settings.role)


def _own() -> None:
    _use.owned = True
    if not _use.exit_hook:
        atexit.register(_shutdown_owned)
        _use.exit_hook = True


def split_address(address: str) -> tuple[str, int] | None:
    """Return the host and port of a `host:port` address, or `None` when it has no valid port."""
    host, separator, port = address.rpartition(":")
    if not separator or not host or not port.isdigit():
        return None
    return host.strip("[]"), int(port)


def same_address(configured: str, current: str) -> bool:
    """Return whether two `host:port` addresses name the same Ray cluster.

    The ports must match. The hosts match when they are equal, resolve to the same IP address,
    or both resolve to addresses of this machine (a loopback address or Ray's node address).
    """
    if configured == current:
        return True
    first, second = split_address(configured), split_address(current)
    if first is None or second is None or first[1] != second[1]:
        return False
    ips = {_resolve(first[0]), _resolve(second[0])}
    if len(ips) == 1:
        return True
    local = ray.util.get_node_ip_address()
    return all(ip.startswith("127.") or ip in ("::1", local) for ip in ips)


def _resolve(host: str) -> str:
    try:
        return socket.gethostbyname(host)
    except OSError:
        return host


def connect(address: str, connect_timeout: float) -> None:
    """Connect this process to the Ray cluster at `address` within `connect_timeout` seconds.

    First checks that the address accepts TCP connections, then runs `ray.init(address=...)`
    in a helper thread joined with the time left. If the helper is still running at the
    deadline, it is left to finish and disconnects at once if it connects later.

    Raises:
        RayClusterUnreachableError: the address is not `host:port`, refuses TCP connections,
            Ray does not connect in time, or `ray.init` fails

    """
    parts = split_address(address)
    if parts is None:
        raise RayClusterUnreachableError(address, "the address must be host:port")
    deadline = time.monotonic() + connect_timeout
    try:
        with socket.create_connection(parts, timeout=connect_timeout):
            pass
    except OSError as error:
        raise RayClusterUnreachableError(
            address, f"no TCP connection within {connect_timeout:g} seconds: {error}"
        ) from error

    os.environ.setdefault(UV_RUNTIME_ENV_VARIABLE, "0")
    attempt = _ConnectAttempt(address)
    attempt.start()
    attempt.join(max(deadline - time.monotonic(), 0.0))
    if attempt.give_up():
        raise RayClusterUnreachableError(
            address,
            f"Ray did not connect within {connect_timeout:g} seconds; check that the address is "
            "the GCS address of a running Ray cluster",
        )
    if attempt.error is not None:
        if ray.is_initialized():
            ray.shutdown()
        raise RayClusterUnreachableError(address, connect_failure_reason(attempt.error)) from attempt.error


def connect_failure_reason(error: BaseException) -> str:
    """Return the reason to give for a failed `ray.init(address=...)`."""
    if _NO_LOCAL_NODE_MARKER in str(error):
        return NOT_A_NODE_REASON
    return f"{type(error).__name__}: {error}"


class _ConnectAttempt(threading.Thread):
    """`ray.init(address=...)` in a daemon thread, so the caller can stop waiting for it."""

    def __init__(self, address: str) -> None:
        super().__init__(name=f"nornir-ray-connect-{address}", daemon=True)
        self.address = address
        self.error: BaseException | None = None
        self._lock = threading.Lock()
        self._abandoned = False
        self._done = False

    def run(self) -> None:
        try:
            ray.init(address=self.address)
        except BaseException as error:  # reported to the caller, or dropped once abandoned
            self.error = error
        with self._lock:
            self._done = True
            abandoned = self._abandoned
        if abandoned and self.error is None:
            logger.warning("Ray connected to %s after the runner gave up; disconnecting", self.address)
            ray.shutdown()

    def give_up(self) -> bool:
        """Return `True`, and mark the attempt abandoned, when it has not finished yet."""
        with self._lock:
            if self._done:
                return False
            self._abandoned = True
            return True


def release() -> None:
    """Stop counting one runner as a user; when none is left, stop or disconnect the Ray the runners set up.

    A local Ray the runners started stops. A cluster the runners connected to keeps running;
    this process disconnects from it.
    """
    with _use.lock:
        _use.users = max(_use.users - 1, 0)
        if _use.users == 0 and _use.owned:
            _use.owned = False
            if ray.is_initialized():
                ray.shutdown()
                logger.info("Stopped or disconnected the Ray set up by the runners")
            _stop_keeper()


def _shutdown_owned() -> None:
    with _use.lock:
        if _use.owned and ray.is_initialized():
            ray.shutdown()
        _use.owned = False
        _stop_keeper()


def _stop_keeper() -> None:
    """Let the thread that started the local Ray end; the caller holds `_use.lock`."""
    keeper, _use.keeper = _use.keeper, None
    if keeper is not None:
        keeper.stop()


def owns_ray() -> bool:
    """Return whether the runners of this process started the Ray they use, or connected to it."""
    with _use.lock:
        return _use.owned


PoolKey = tuple[str, int, int, int]


class _Pools:
    """The worker pools of the process, by pool settings, with the number of runners using each."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.pools: dict[PoolKey, WorkerPool] = {}
        self.users: dict[PoolKey, int] = {}


_pools = _Pools()


def _pool_key(settings: RunnerSettings) -> PoolKey:
    return (settings.role, settings.workers_per_node, settings.hosts_per_worker, settings.max_abandoned_calls)


def acquire_pool(settings: RunnerSettings) -> WorkerPool:
    """Return the pool shared by the runners with the same pool settings, and count one more user.

    The pool settings are the role (which decides the nodes), `workers_per_node`,
    `hosts_per_worker` and `max_abandoned_calls`. A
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


def worker_nodes(role: str) -> list[str]:
    """Return the IDs of the live nodes that can run workers in `role`.

    A node qualifies when it is alive and has `CPU > 0`. In role `server` the node of this
    process (the driver) is excluded, so the server runs no host itself (FR-008).
    """
    nodes: list[dict[str, Any]] = ray.nodes()
    excluded = ray.get_runtime_context().get_node_id() if role == "server" else None
    return sorted(
        node["NodeID"]
        for node in nodes
        if node.get("Alive") and node.get("Resources", {}).get("CPU", 0) > 0 and node["NodeID"] != excluded
    )
