"""Simulated connection plugins, sync and async, that open no network session.

They follow the Nornir 3.7.0b1 connection plugin protocols in
`nornir/core/plugins/connections.py`:

- `SimConnection` is a legacy sync plugin (`ConnectionPlugin`), registered as `sim` under
  the entry-point group `nornir.plugins.connections`.
- `AsyncSimConnection` is a capability-aware asyncio plugin (`AsyncCapabilityConnectionPlugin`),
  registered as `sim_async` under `nornir.plugins.capability_connections`. Nornir opens async
  connections only through that register, so the async variant cannot live in the legacy one.

Each open is recorded in `SessionCounter` under the host's `hostname`, and each close too.
A test marks a host's session broken with `sim.counter.mark_broken(host)`; `get_session` and
`aget_session` then close the open session and open a new one, through public `Host` methods.
"""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import ray

from sim.counter import get_counter

if TYPE_CHECKING:
    from nornir.core.configuration import Config
    from nornir.core.plugins.connections import ConnectionCapability
    from nornir.core.task import Task

SYNC_CONNECTION = "sim"
ASYNC_CONNECTION = "sim_async"

_session_ids = itertools.count(1)
_session_ids_lock = threading.Lock()


def _next_session_id() -> int:
    with _session_ids_lock:
        return next(_session_ids)


@dataclass
class SimSession:
    """The object a simulated connection exposes as `connection`."""

    hostname: str
    mode: str
    session_id: int = field(default_factory=_next_session_id)
    closed: bool = False
    users: int = 0
    _users_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def enter(self) -> bool:
        """Count one more call using the session; return whether another call was already using it."""
        with self._users_lock:
            self.users += 1
            return self.users > 1

    def leave(self) -> None:
        """Count one call fewer using the session."""
        with self._users_lock:
            self.users -= 1

    def send(self, command: str) -> str:
        """Return a fixed answer, as a device would answer a command."""
        if self.closed:
            msg = f"session {self.session_id} to {self.hostname} is closed"
            raise ConnectionError(msg)
        return f"{self.hostname}: {command}"


class SimConnection:
    """Legacy sync connection plugin that records each open and close in `SessionCounter`."""

    def __init__(self) -> None:
        self._session: SimSession | None = None

    def open(
        self,
        hostname: str | None,
        username: str | None,
        password: str | None,
        port: int | None,
        platform: str | None,
        extras: dict[str, Any] | None = None,
        configuration: Config | None = None,
    ) -> None:
        name = hostname or ""
        ray.get(get_counter().record_open.remote(name))
        self._session = SimSession(hostname=name, mode="sync")

    def close(self) -> None:
        if self._session is not None and not self._session.closed:
            self._session.closed = True
            ray.get(get_counter().record_close.remote(self._session.hostname))

    @property
    def connection(self) -> SimSession | None:
        return self._session


class AsyncSimConnection:
    """Capability-aware asyncio connection plugin that records each open and close."""

    def __init__(self) -> None:
        self._session: SimSession | None = None

    def get_capabilities(self) -> frozenset[ConnectionCapability]:
        return frozenset({"asyncio"})

    async def aopen(
        self,
        hostname: str | None,
        username: str | None,
        password: str | None,
        port: int | None,
        platform: str | None,
        extras: dict[str, Any] | None = None,
        configuration: Config | None = None,
    ) -> None:
        name = hostname or ""
        await get_counter().record_open.remote(name)
        self._session = SimSession(hostname=name, mode="asyncio")

    async def aclose(self) -> None:
        if self._session is not None and not self._session.closed:
            self._session.closed = True
            await get_counter().record_close.remote(self._session.hostname)

    @property
    def connection(self) -> SimSession | None:
        return self._session


def get_session(task: Task) -> SimSession:
    """Return the host's open `sim` session; reopen it first when a test marked it broken."""
    host = task.host
    counter = get_counter()
    name = host.hostname or host.name
    if host.connection_mode(SYNC_CONNECTION) is not None and ray.get(counter.is_broken.remote(name)):
        host.close_connection(SYNC_CONNECTION)
        ray.get(counter.clear_broken.remote(name))
    return host.get_connection(SYNC_CONNECTION, task.nornir.config)


async def aget_session(task: Task) -> SimSession:
    """Return the host's open `sim_async` session; reopen it first when it was marked broken."""
    host = task.host
    counter = get_counter()
    name = host.hostname or host.name
    if host.connection_mode(ASYNC_CONNECTION) is not None and await counter.is_broken.remote(name):
        await host.aclose_connection(ASYNC_CONNECTION)
        await counter.clear_broken.remote(name)
    return await host.aget_connection(ASYNC_CONNECTION, task.nornir.config)
