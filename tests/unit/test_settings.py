"""Runner and host settings (data-model.md `RunnerSettings`, `HostSettings`; research R8, R10)."""

from __future__ import annotations

import dataclasses
import logging
import math
from typing import Any

import pytest
from nornir.core.inventory import Host
from sim.inventory import make_nornir

from nornir_ray import RunnerSettingsError
from nornir_ray.settings import (
    OPTION_NAMES,
    HostSettings,
    RunnerSettings,
    check_role_address,
    merge_settings,
    validate_options,
)

NO_ENV: dict[str, str] = {}


# Precedence and sources


def test_defaults_without_any_source() -> None:
    settings = merge_settings({}, {}, NO_ENV)
    assert settings == RunnerSettings(
        address=None,
        role="both",
        workers_per_node=4,
        hosts_per_worker=16,
        max_abandoned_calls=4,
        per_host_timeout=None,
        timeout=None,
        connect_timeout=10.0,
        worker_start_timeout=60.0,
        site_key=None,
        sources=dict.fromkeys(OPTION_NAMES, "default"),
    )


def test_option_names_match_the_runner_settings_fields() -> None:
    fields = [field.name for field in dataclasses.fields(RunnerSettings)]
    assert [*OPTION_NAMES, "sources"] == fields


def test_code_wins_over_configuration_and_environment() -> None:
    settings = merge_settings(
        {"address": "10.0.0.1:6379", "workers_per_node": 2},
        {"address": "10.0.0.2:6379", "workers_per_node": 3},
        {"RAY_ADDRESS": "10.0.0.3:6379"},
    )
    assert settings.address == "10.0.0.1:6379"
    assert settings.workers_per_node == 2
    assert settings.sources["address"] == "code"
    assert settings.sources["workers_per_node"] == "code"


def test_configuration_wins_over_environment_and_defaults() -> None:
    settings = merge_settings({}, {"address": "10.0.0.2:6379", "hosts_per_worker": 8}, {"RAY_ADDRESS": "10.0.0.3:6379"})
    assert settings.address == "10.0.0.2:6379"
    assert settings.hosts_per_worker == 8
    assert settings.sources["address"] == "config"
    assert settings.sources["hosts_per_worker"] == "config"
    assert settings.sources["workers_per_node"] == "default"


def test_environment_gives_the_address_only() -> None:
    settings = merge_settings({}, {}, {"RAY_ADDRESS": "10.0.0.3:6379", "RAY_ROLE": "server"})
    assert settings.address == "10.0.0.3:6379"
    assert settings.sources["address"] == "env"
    assert settings.role == "worker"


def test_empty_environment_address_is_ignored() -> None:
    settings = merge_settings({}, {}, {"RAY_ADDRESS": ""})
    assert settings.address is None
    assert settings.sources["address"] == "default"


def test_none_values_do_not_count() -> None:
    settings = merge_settings({"address": None, "role": None}, {"workers_per_node": None}, NO_ENV)
    assert settings.address is None
    assert settings.workers_per_node == 4
    assert settings.sources["workers_per_node"] == "default"


def test_merge_reads_the_process_environment_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RAY_ADDRESS", "10.0.0.4:6379")
    assert merge_settings({}, {}).address == "10.0.0.4:6379"


# Role defaults


def test_role_defaults_to_both_without_an_address() -> None:
    settings = merge_settings({}, {}, NO_ENV)
    assert settings.role == "both"
    assert settings.sources["role"] == "default"


def test_role_defaults_to_worker_with_an_address() -> None:
    settings = merge_settings({}, {"address": "10.0.0.1:6379"}, NO_ENV)
    assert settings.role == "worker"
    assert settings.sources["role"] == "default"


def test_given_role_is_kept() -> None:
    settings = merge_settings({"role": "server"}, {"address": "10.0.0.1:6379"}, NO_ENV)
    assert settings.role == "server"
    assert settings.sources["role"] == "code"


# Role and address check, after the merge


@pytest.mark.parametrize("role", ["server", "worker"])
def test_cluster_role_without_an_address_fails_the_check(role: str) -> None:
    settings = merge_settings({"role": role}, {}, NO_ENV)
    with pytest.raises(RunnerSettingsError) as caught:
        check_role_address(settings)
    assert caught.value.field == "address"
    assert caught.value.value is None
    assert caught.value.source == "default"
    assert role in str(caught.value)
    assert "address" in str(caught.value)


def test_role_in_code_with_the_address_in_configuration_is_accepted() -> None:
    """Spec story 4, scenario 4: the check runs after the merge, not at creation."""
    validate_options({"role": "server"}, "code")
    settings = merge_settings({"role": "server"}, {"address": "10.0.0.1:6379"}, NO_ENV)
    check_role_address(settings)


@pytest.mark.parametrize("role", ["server", "worker"])
def test_cluster_role_with_an_address_from_the_environment_passes_the_check(role: str) -> None:
    check_role_address(merge_settings({"role": role}, {}, {"RAY_ADDRESS": "10.0.0.3:6379"}))


def test_role_both_without_an_address_passes_the_check() -> None:
    check_role_address(merge_settings({}, {}, NO_ENV))


# Validation of every constrained field

INVALID: list[tuple[str, Any]] = [
    ("address", ""),
    ("address", 6379),
    ("role", "boss"),
    ("role", 1),
    ("workers_per_node", 0),
    ("workers_per_node", -1),
    ("workers_per_node", 1.5),
    ("workers_per_node", True),
    ("workers_per_node", "4"),
    ("hosts_per_worker", 0),
    ("hosts_per_worker", 2.0),
    ("max_abandoned_calls", -1),
    ("max_abandoned_calls", False),
    ("per_host_timeout", 0),
    ("per_host_timeout", -5.0),
    ("per_host_timeout", math.inf),
    ("per_host_timeout", math.nan),
    ("per_host_timeout", "10"),
    ("per_host_timeout", True),
    ("timeout", 0.0),
    ("timeout", math.inf),
    ("connect_timeout", 0),
    ("connect_timeout", -1),
    ("connect_timeout", math.inf),
    ("worker_start_timeout", 0),
    ("worker_start_timeout", math.nan),
    ("site_key", ""),
    ("site_key", 3),
]

VALID: list[tuple[str, Any]] = [
    ("address", "10.0.0.1:6379"),
    ("role", "both"),
    ("role", "server"),
    ("role", "worker"),
    ("workers_per_node", 1),
    ("hosts_per_worker", 1),
    ("max_abandoned_calls", 0),
    ("per_host_timeout", 0.5),
    ("per_host_timeout", 30),
    ("timeout", 120),
    ("connect_timeout", 2.5),
    ("worker_start_timeout", 1),
    ("site_key", "location"),
]


@pytest.mark.parametrize(("field", "value"), INVALID)
@pytest.mark.parametrize("source", ["code", "config"])
def test_invalid_value_names_field_value_and_source(field: str, value: Any, source: str) -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        validate_options({field: value}, source)  # ty: ignore[invalid-argument-type]
    error = caught.value
    assert error.field == field
    assert error.value is value or error.value == value
    assert error.source == source
    message = str(error)
    assert field in message
    assert repr(value) in message
    assert source in message


@pytest.mark.parametrize(("field", "value"), INVALID)
def test_invalid_configuration_value_fails_the_merge(field: str, value: Any) -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        merge_settings({}, {field: value}, NO_ENV)
    assert caught.value.source == "config"


def test_invalid_environment_address_fails_the_merge() -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        merge_settings({}, {}, {"RAY_ADDRESS": "   "})
    assert caught.value.field == "address"
    assert caught.value.source == "env"


@pytest.mark.parametrize(("field", "value"), VALID)
def test_valid_value_is_accepted(field: str, value: Any) -> None:
    assert validate_options({field: value}, "code") == {field: value}
    settings = merge_settings({field: value}, {}, NO_ENV)
    assert getattr(settings, field) == value


def test_integer_seconds_become_floats() -> None:
    settings = merge_settings({"connect_timeout": 5, "per_host_timeout": 30}, {}, NO_ENV)
    assert isinstance(settings.connect_timeout, float)
    assert isinstance(settings.per_host_timeout, float)


def test_unknown_option_is_rejected_in_code() -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        validate_options({"colour": 1}, "code")
    assert caught.value.field == "colour"
    assert caught.value.source == "code"
    assert "unknown" in str(caught.value)


def test_unknown_option_is_rejected_in_configuration_at_merge() -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        merge_settings({}, {"workers": 4}, NO_ENV)
    assert caught.value.field == "workers"
    assert caught.value.source == "config"


def test_runner_settings_are_frozen() -> None:
    settings = merge_settings({}, {}, NO_ENV)
    with pytest.raises(dataclasses.FrozenInstanceError):
        settings.role = "server"  # ty: ignore[invalid-assignment]


# Host settings


def _host(**inventory: Any) -> Host:
    nr = make_nornir(**inventory)
    return nr.inventory.hosts["r1"]


def test_host_site_from_its_own_data() -> None:
    host = _host(hosts={"r1": {"data": {"ray": {"site": "paris"}}}})
    assert HostSettings.from_host(host).site == "paris"


def test_host_site_inherited_from_a_group() -> None:
    host = _host(hosts={"r1": {"groups": ["eu"]}}, groups={"eu": {"data": {"ray": {"site": "london"}}}})
    assert HostSettings.from_host(host).site == "london"


def test_host_site_inherited_from_the_defaults() -> None:
    host = _host(hosts={"r1": {}}, defaults={"data": {"ray": {"site": "berlin"}}})
    assert HostSettings.from_host(host).site == "berlin"


def test_host_value_wins_over_group_and_defaults() -> None:
    host = _host(
        hosts={"r1": {"groups": ["eu"], "data": {"ray": {"site": "paris"}}}},
        groups={"eu": {"data": {"ray": {"site": "london"}}}},
        defaults={"data": {"ray": {"site": "berlin"}}},
    )
    assert HostSettings.from_host(host).site == "paris"


def test_host_without_site_has_none() -> None:
    assert HostSettings.from_host(_host(hosts={"r1": {}})).site is None
    assert HostSettings.from_host(_host(hosts={"r1": {"data": {"ray": {}}}})).site is None


def test_site_key_reads_another_data_key() -> None:
    host = _host(
        hosts={"r1": {"groups": ["eu"], "data": {"ray": {"site": "paris"}}}},
        groups={"eu": {"data": {"location": "madrid"}}},
    )
    assert HostSettings.from_host(host, site_key="location").site == "madrid"


def test_site_key_missing_gives_none() -> None:
    host = _host(hosts={"r1": {"data": {"ray": {"site": "paris"}}}})
    assert HostSettings.from_host(host, site_key="location").site is None


def test_unknown_keys_under_ray_are_logged_and_ignored(caplog: pytest.LogCaptureFixture) -> None:
    host = _host(hosts={"r1": {"data": {"ray": {"site": "paris", "zone": "b", "priority": 2}}}})
    with caplog.at_level(logging.WARNING, logger="nornir_ray"):
        settings = HostSettings.from_host(host)
    assert settings.site == "paris"
    warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "r1" in message
    assert "priority" in message
    assert "zone" in message


def test_known_keys_log_nothing(caplog: pytest.LogCaptureFixture) -> None:
    host = _host(hosts={"r1": {"data": {"ray": {"site": "paris"}}}})
    with caplog.at_level(logging.WARNING, logger="nornir_ray"):
        HostSettings.from_host(host)
    assert not caplog.records


@pytest.mark.parametrize(
    ("layers", "source"),
    [
        (({"role": "both", "address": "10.0.0.1:6379"}, {}, NO_ENV), "code"),
        (({"role": "both"}, {"address": "10.0.0.1:6379"}, NO_ENV), "config"),
        (({}, {"role": "both", "address": "10.0.0.1:6379"}, NO_ENV), "config"),
        (({"role": "both"}, {}, {"RAY_ADDRESS": "10.0.0.1:6379"}), "env"),
    ],
)
def test_role_both_with_an_address_fails_the_check(
    layers: tuple[dict[str, Any], dict[str, Any], dict[str, str]], source: str
) -> None:
    """Role `both` runs a local Ray, so an address would be ignored; the run fails instead."""
    with pytest.raises(RunnerSettingsError) as caught:
        check_role_address(merge_settings(*layers))
    assert (caught.value.field, caught.value.value, caught.value.source) == ("address", "10.0.0.1:6379", source)
    assert "both" in str(caught.value)


# Options of a runner that InitNornir builds from the configuration


def _load_runner(options: dict[str, Any]) -> Any:
    from nornir.core.configuration import Config
    from nornir.init_nornir import load_runner

    return load_runner(Config.from_dict(runner={"plugin": "ray", "options": options}))


def test_invalid_option_from_the_configuration_names_the_configuration() -> None:
    """Story 4: `InitNornir` passes `runner.options` to the runner; the error names `config`, not `code`."""
    with pytest.raises(RunnerSettingsError) as caught:
        _load_runner({"workers_per_node": 0})
    assert (caught.value.field, caught.value.source) == ("workers_per_node", "config")


def test_unknown_option_from_the_configuration_names_the_configuration() -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        _load_runner({"colour": "blue"})
    assert (caught.value.field, caught.value.source) == ("colour", "config")


def test_invalid_option_in_code_still_names_the_code() -> None:
    from nornir_ray import RayRunner

    with pytest.raises(RunnerSettingsError) as caught:
        RayRunner(workers_per_node=0)
    assert (caught.value.field, caught.value.source) == ("workers_per_node", "code")
