"""Detached host copies and their fingerprint (data-model.md `HostSlot.fingerprint`; research R5)."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from nornir.core.configuration import Config
from nornir.core.inventory import ConnectionOptions, Host
from nornir.core.plugins.connections import (
    CapabilityConnectionPluginRegister,
    ConnectionCapability,
    ConnectionPluginRegister,
)
from ray import cloudpickle
from sim.inventory import build_inventory

from nornir_ray._nornir_adapter import detach_host, host_fingerprint

SYNC = "unit_sync"
ASYNC = "unit_async"


class _SyncSession:
    """Legacy sync plugin whose session holds a lock, so it cannot be pickled."""

    def __init__(self) -> None:
        self.session: threading.Lock | None = None

    def open(self, hostname: str | None, *args: Any, **kwargs: Any) -> None:
        self.session = threading.Lock()

    def close(self) -> None:
        self.session = None

    @property
    def connection(self) -> threading.Lock | None:
        return self.session


class _AsyncSession:
    """Capability-aware asyncio plugin whose session holds a lock."""

    def __init__(self) -> None:
        self.session: threading.Lock | None = None

    def get_capabilities(self) -> frozenset[ConnectionCapability]:
        return frozenset({"asyncio"})

    async def aopen(self, hostname: str | None, *args: Any, **kwargs: Any) -> None:
        self.session = threading.Lock()

    async def aclose(self) -> None:
        self.session = None

    @property
    def connection(self) -> threading.Lock | None:
        return self.session


@pytest.fixture
def plugins() -> Iterator[None]:
    ConnectionPluginRegister.register(SYNC, _SyncSession)
    CapabilityConnectionPluginRegister.register(ASYNC, _AsyncSession)
    yield
    ConnectionPluginRegister.deregister(SYNC)
    CapabilityConnectionPluginRegister.deregister(ASYNC)


def _inventory_host(**changes: Any) -> Host:
    host: dict[str, Any] = {
        "hostname": "10.0.0.1",
        "port": 22,
        "username": "admin",
        "password": "secret",
        "platform": "ios",
        "groups": ["core"],
        "data": {"role": "spine", "ray": {"site": "paris"}},
        "connection_options": {"sim": {"extras": {"timeout": 5}}},
    }
    host.update(changes)
    groups = {"core": {"data": {"tier": 1}, "platform": "ios"}}
    defaults = {"username": "default-user", "data": {"vendor": "acme"}}
    return build_inventory({"r1": host}, groups, defaults).hosts["r1"]


def test_detached_copy_has_no_open_sessions(plugins: None) -> None:
    host = _inventory_host()
    host.open_connection(SYNC, configuration=Config())
    asyncio.run(host.aopen_connection(ASYNC, configuration=Config()))

    copy = detach_host(host)

    assert copy is not host
    assert copy.connections == {}
    assert copy.connection_mode(SYNC) is None
    assert copy.connection_mode(ASYNC) is None
    # The original keeps its sessions.
    assert host.connection_mode(SYNC) == "sync"
    assert host.connection_mode(ASYNC) == "asyncio"
    # Without the sessions, the copy can travel to a worker.
    cloudpickle.dumps(copy)
    asyncio.run(host.aclose_connections())


def test_detached_copy_can_open_its_own_sessions(plugins: None) -> None:
    host = _inventory_host()
    host.open_connection(SYNC, configuration=Config())
    copy = detach_host(host)
    copy.open_connection(SYNC, configuration=Config())
    assert copy.get_connection(SYNC, Config()) is not host.get_connection(SYNC, Config())
    copy.close_connections()
    host.close_connections()


def test_detached_copy_keeps_the_inventory_data() -> None:
    host = _inventory_host()
    copy = cloudpickle.loads(cloudpickle.dumps(detach_host(host)))
    assert copy.name == "r1"
    assert copy.hostname == "10.0.0.1"
    assert copy.port == 22
    assert copy.platform == "ios"
    assert copy.username == "admin"
    assert copy.password == "secret"
    assert [group.name for group in copy.groups] == ["core"]
    assert copy.get("tier") == 1
    assert copy.get("vendor") == "acme"
    assert copy.defaults.username == "default-user"
    assert copy.data == {"role": "spine", "ray": {"site": "paris"}}
    assert copy.get_connection_parameters("sim").extras == {"timeout": 5}


def test_fingerprint_is_equal_for_equal_inventory_data(plugins: None) -> None:
    first = _inventory_host()
    second = _inventory_host()
    second.open_connection(SYNC, configuration=Config())
    assert host_fingerprint(first) == host_fingerprint(second)
    assert host_fingerprint(first) == host_fingerprint(first)
    second.close_connections()


def _change_group_data(host: Host) -> None:
    host.groups[0].data["tier"] = 2


def _change_defaults(host: Host) -> None:
    host.defaults.username = "other"


def _change_connection_options(host: Host) -> None:
    host.connection_options["sim"] = ConnectionOptions(extras={"timeout": 6})


CHANGES: dict[str, Callable[[Host], None]] = {
    "hostname": lambda host: setattr(host, "hostname", "10.0.0.2"),
    "port": lambda host: setattr(host, "port", 830),
    "platform": lambda host: setattr(host, "platform", "eos"),
    "username": lambda host: setattr(host, "username", "ops"),
    "password": lambda host: setattr(host, "password", "rotated"),
    "data": lambda host: host.data.update(role="leaf"),
    "group data": _change_group_data,
    "defaults": _change_defaults,
    "connection options": _change_connection_options,
}


@pytest.mark.parametrize("change", CHANGES.values(), ids=CHANGES.keys())
def test_fingerprint_differs_when_inventory_data_changes(change: Callable[[Host], None]) -> None:
    host = _inventory_host()
    before = host_fingerprint(host)
    change(host)
    assert host_fingerprint(host) != before


def test_fingerprint_differs_for_another_host_name() -> None:
    first = build_inventory({"r1": {"hostname": "x"}, "r2": {"hostname": "x"}}).hosts
    assert host_fingerprint(first["r1"]) != host_fingerprint(first["r2"])


def test_fingerprint_is_a_hex_string() -> None:
    fingerprint = host_fingerprint(_inventory_host())
    assert isinstance(fingerprint, str)
    int(fingerprint, 16)
