"""Runner settings and host settings (FR-005 to FR-009, research R8 and R10).

Runner settings come from four layers, in this order: options given in code, the Nornir
configuration (`runner.options`), the `RAY_ADDRESS` environment variable (address only), and
the defaults. `merge_settings` builds the result and records where each value came from.

The check that roles `server` and `worker` have an address, and that role `both` has none, is
`check_role_address`, called after the merge: a role given in code with the address only in the
configuration is valid.
"""

from __future__ import annotations

import logging
import math
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, cast

from nornir.core.inventory import Host

from nornir_ray.errors import RunnerSettingsError

logger = logging.getLogger(__name__)

Role = Literal["both", "server", "worker"]
Source = Literal["code", "config", "env", "default"]

ROLES: tuple[Role, ...] = ("both", "server", "worker")
CLUSTER_ROLES: tuple[Role, ...] = ("server", "worker")
ADDRESS_VARIABLE = "RAY_ADDRESS"
HOST_SETTINGS_KEY = "ray"
HOST_SETTINGS_FIELDS = ("site",)


@dataclass(frozen=True)
class RunnerSettings:
    """Settings for the whole run, after the sources are merged."""

    address: str | None
    role: Role
    workers_per_node: int
    hosts_per_worker: int
    max_abandoned_calls: int
    per_host_timeout: float | None
    timeout: float | None
    connect_timeout: float
    worker_start_timeout: float
    site_key: str | None
    sources: dict[str, Source]


OPTION_NAMES: tuple[str, ...] = (
    "address",
    "role",
    "workers_per_node",
    "hosts_per_worker",
    "max_abandoned_calls",
    "per_host_timeout",
    "timeout",
    "connect_timeout",
    "worker_start_timeout",
    "site_key",
)

# `role` has no fixed default: it depends on whether an address is resolved (FR-009).
_DEFAULTS: dict[str, Any] = {
    "address": None,
    "workers_per_node": 4,
    "hosts_per_worker": 16,
    "max_abandoned_calls": 4,
    "per_host_timeout": None,
    "timeout": None,
    "connect_timeout": 10.0,
    "worker_start_timeout": 60.0,
    "site_key": None,
}


def _non_empty_string(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return None
    return "must be a non-empty string"


def _role(value: Any) -> str | None:
    if value in ROLES and isinstance(value, str):
        return None
    return "must be 'both', 'server' or 'worker'"


def _integer_at_least(minimum: int) -> Callable[[Any], str | None]:
    def check(value: Any) -> str | None:
        if isinstance(value, int) and not isinstance(value, bool) and value >= minimum:
            return None
        return f"must be an integer of at least {minimum}"

    return check


def _positive_seconds(value: Any) -> str | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0:
        return None
    return "must be a positive, finite number of seconds"


_CHECKS: dict[str, Callable[[Any], str | None]] = {
    "address": _non_empty_string,
    "role": _role,
    "workers_per_node": _integer_at_least(1),
    "hosts_per_worker": _integer_at_least(1),
    "max_abandoned_calls": _integer_at_least(0),
    "per_host_timeout": _positive_seconds,
    "timeout": _positive_seconds,
    "connect_timeout": _positive_seconds,
    "worker_start_timeout": _positive_seconds,
    "site_key": _non_empty_string,
}

_SECONDS = ("per_host_timeout", "timeout", "connect_timeout", "worker_start_timeout")


def validate_options(options: Mapping[str, Any], source: Source) -> dict[str, Any]:
    """Check the options of one layer and return those that are set.

    A `None` value counts as not set. Raises `RunnerSettingsError` for an unknown option name
    or an invalid value, naming the field, the value and `source`.
    """
    valid: dict[str, Any] = {}
    for name, value in options.items():
        if name not in _CHECKS:
            known = ", ".join(OPTION_NAMES)
            raise RunnerSettingsError(name, value, source, f"unknown option; known options are {known}")
        if value is None:
            continue
        problem = _CHECKS[name](value)
        if problem is not None:
            raise RunnerSettingsError(name, value, source, problem)
        valid[name] = value
    return valid


def merge_settings(
    code: Mapping[str, Any],
    config: Mapping[str, Any] | None,
    environ: Mapping[str, str] | None = None,
) -> RunnerSettings:
    """Merge code options, configuration options, `RAY_ADDRESS` and the defaults.

    `environ` defaults to the process environment. Raises `RunnerSettingsError` when a layer
    holds an unknown option name or an invalid value.
    """
    if environ is None:
        environ = os.environ
    layers: list[tuple[Source, dict[str, Any]]] = [
        ("code", validate_options(code, "code")),
        ("config", validate_options(config or {}, "config")),
    ]
    env_address = environ.get(ADDRESS_VARIABLE)
    if env_address:
        layers.append(("env", validate_options({"address": env_address}, "env")))

    values: dict[str, Any] = {}
    sources: dict[str, Source] = {}
    for name in OPTION_NAMES:
        for source, layer in layers:
            if name in layer:
                values[name] = layer[name]
                sources[name] = source
                break
        else:
            if name == "role":
                values[name] = "both" if values["address"] is None else "worker"
            else:
                values[name] = _DEFAULTS[name]
            sources[name] = "default"

    for name in _SECONDS:
        if values[name] is not None:
            values[name] = float(values[name])
    return RunnerSettings(**values, sources=sources)


def check_role_address(settings: RunnerSettings) -> None:
    """Raise `RunnerSettingsError` when role `server` or `worker` has no address, or role `both` has one.

    Role `both` runs workers on a local Ray, so an address would be ignored; the run fails
    instead, naming where the address came from.
    """
    if settings.role == "both" and settings.address is not None:
        raise RunnerSettingsError(
            "address",
            settings.address,
            settings.sources["address"],
            f"role 'both' (from {settings.sources['role']}) runs a local Ray and takes no address; "
            f"remove the address, or use role 'worker' or 'server' to run on the cluster at that address",
        )
    if settings.role in CLUSTER_ROLES and settings.address is None:
        raise RunnerSettingsError(
            "address",
            None,
            settings.sources["address"],
            f"role {settings.role!r} (from {settings.sources['role']}) requires an address; set it in code, "
            f"in the Nornir configuration (runner.options.address) or in {ADDRESS_VARIABLE}",
        )


@dataclass(frozen=True)
class HostSettings:
    """Settings for one host, read from its inventory key `ray`."""

    site: str | None

    @classmethod
    def from_host(cls, host: Host, site_key: str | None = None) -> HostSettings:
        """Read the host's settings, with Nornir's inheritance through groups and defaults.

        With `site_key` set, the site is read from that data key instead of `ray.site`.
        Unknown keys under `ray` are logged at warning level and ignored.
        """
        raw = host.get(HOST_SETTINGS_KEY)
        options: Mapping[str, Any] = cast("Mapping[str, Any]", raw) if isinstance(raw, Mapping) else {}
        if raw is not None and not isinstance(raw, Mapping):
            logger.warning("Host %r: inventory key %r is not a mapping and is ignored", host.name, HOST_SETTINGS_KEY)
        unknown = sorted(str(key) for key in options if key not in HOST_SETTINGS_FIELDS)
        if unknown:
            logger.warning(
                "Host %r: unknown keys under %r are ignored: %s", host.name, HOST_SETTINGS_KEY, ", ".join(unknown)
            )
        site = host.get(site_key) if site_key is not None else options.get("site")
        return cls(site=None if site is None else str(site))
