"""Build `Nornir` objects with simulated hosts from plain dicts.

The dicts follow the layout of Nornir's `SimpleInventory` files (`hostname`, `port`,
`username`, `password`, `platform`, `groups`, `data`, `connection_options`). Only public
Nornir classes are used.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from nornir.core import Nornir
from nornir.core.configuration import Config
from nornir.core.inventory import (
    ConnectionOptions,
    Defaults,
    Group,
    Groups,
    Host,
    Hosts,
    Inventory,
    ParentGroups,
)
from nornir.core.plugins.connections import CapabilityConnectionPluginRegister, ConnectionPluginRegister
from nornir.core.plugins.runners import RunnerPlugin
from nornir.core.processor import Processor, Processors

_ATTRIBUTES = ("hostname", "port", "username", "password", "platform")


def host_name(index: int) -> str:
    """Return the name of the simulated host number `index`."""
    return f"host{index:04d}"


def host_dicts(count: int, **common: Any) -> dict[str, dict[str, Any]]:
    """Return `count` host dicts named `host0000`, `host0001`, ...; each gets a copy of `common`.

    Every host gets `hostname` equal to its name unless `common` sets one, so the simulated
    connections record their sessions under the host name.
    """
    hosts = {}
    for index in range(count):
        name = host_name(index)
        hosts[name] = {"hostname": name, **{key: _copy(value) for key, value in common.items()}}
    return hosts


def _copy(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _copy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_copy(item) for item in value]
    return value


def _connection_options(data: Mapping[str, Any] | None) -> dict[str, ConnectionOptions]:
    return {
        name: ConnectionOptions(
            hostname=options.get("hostname"),
            port=options.get("port"),
            username=options.get("username"),
            password=options.get("password"),
            platform=options.get("platform"),
            extras=options.get("extras"),
        )
        for name, options in (data or {}).items()
    }


def _attributes(data: Mapping[str, Any]) -> dict[str, Any]:
    return {key: data.get(key) for key in _ATTRIBUTES}


def build_inventory(
    hosts: Mapping[str, Mapping[str, Any]],
    groups: Mapping[str, Mapping[str, Any]] | None = None,
    defaults: Mapping[str, Any] | None = None,
) -> Inventory:
    """Build an `Inventory` from host, group and defaults dicts.

    Groups may name parent groups; a parent must appear before the groups that use it.
    """
    defaults_data = defaults or {}
    inventory_defaults = Defaults(
        **_attributes(defaults_data),
        data=_copy(defaults_data.get("data")),
        connection_options=_connection_options(defaults_data.get("connection_options")),
    )
    inventory_groups = Groups()
    for name, data in (groups or {}).items():
        group = Group(
            name=name,
            **_attributes(data),
            groups=ParentGroups([inventory_groups[parent] for parent in data.get("groups") or []]),
            data=_copy(data.get("data")),
            defaults=inventory_defaults,
            connection_options=_connection_options(data.get("connection_options")),
        )
        inventory_groups[name] = group
    inventory_hosts = Hosts()
    for name, data in hosts.items():
        inventory_hosts[name] = Host(
            name=name,
            **_attributes(data),
            groups=ParentGroups([inventory_groups[parent] for parent in data.get("groups") or []]),
            data=_copy(data.get("data")),
            defaults=inventory_defaults,
            connection_options=_connection_options(data.get("connection_options")),
        )
    return Inventory(hosts=inventory_hosts, groups=inventory_groups, defaults=inventory_defaults)


def register_connection_plugins() -> None:
    """Register the connection plugins advertised by entry points, as `InitNornir` does."""
    ConnectionPluginRegister.auto_register()
    CapabilityConnectionPluginRegister.auto_register()


def make_nornir(
    count: int = 0,
    *,
    hosts: Mapping[str, Mapping[str, Any]] | None = None,
    groups: Mapping[str, Mapping[str, Any]] | None = None,
    defaults: Mapping[str, Any] | None = None,
    runner: RunnerPlugin | None = None,
    processors: Iterable[Processor] = (),
    config: Mapping[str, Any] | None = None,
) -> Nornir:
    """Return a `Nornir` object over simulated hosts.

    Arguments:
        count: number of hosts to generate with `host_dicts`, used when `hosts` is not given
        hosts: host dicts by host name
        groups: group dicts by group name
        defaults: the defaults dict
        runner: the runner to use; `None` keeps Nornir's default
        processors: processors to attach
        config: configuration sections for `Config.from_dict`, such as `{"runner": {...}}`
    """
    register_connection_plugins()
    inventory = build_inventory(host_dicts(count) if hosts is None else hosts, groups, defaults)
    return Nornir(
        inventory=inventory,
        config=Config.from_dict(**(config or {})),
        processors=Processors(processors),
        runner=runner,
    )
