"""Settings merge at the first run, on the session Ray (spec story 4, scenarios 4 and 5; FR-007, FR-009).

The session Ray is initialized in the test process, so roles `server` and `worker` given its
address use it without connecting again. Another address while it runs is a settings error.
"""

from __future__ import annotations

import pytest
import ray
from sim import counter, tasks
from sim.inventory import make_nornir

from nornir_ray import RayRunner
from nornir_ray.errors import RunnerSettingsError

from .conftest import MakeRunner

OTHER_ADDRESS = "10.255.255.1:6379"
UNUSED_ADDRESS = "10.255.255.2:6379"


@pytest.fixture
def session_address(ray_session: None, monkeypatch: pytest.MonkeyPatch) -> str:
    """The GCS address of the session Ray, with `RAY_ADDRESS` unset for the test."""
    monkeypatch.delenv("RAY_ADDRESS", raising=False)
    return ray.get_runtime_context().gcs_address


def _runner_config(**options: object) -> dict[str, object]:
    return {"runner": {"plugin": "ray", "options": options}}


def _run(runner: RayRunner, config: dict[str, object] | None = None) -> None:
    result = make_nornir(2, runner=runner, config=config).run(tasks.return_value)
    assert not result.failed, {host: multi[0].exception for host, multi in result.items()}


def test_role_in_code_with_address_only_in_configuration_runs(make_runner: MakeRunner, session_address: str) -> None:
    runner = make_runner(role="worker", workers_per_node=1)
    _run(runner, _runner_config(address=session_address))
    assert runner.settings is not None
    assert (runner.settings.role, runner.settings.address) == ("worker", session_address)
    assert runner.settings.sources["address"] == "config"


def test_role_server_without_address_fails_before_any_host_starts(
    make_runner: MakeRunner, session_address: str, session_counter: None
) -> None:
    runner = make_runner(role="server", workers_per_node=1)
    with pytest.raises(RunnerSettingsError, match="requires an address"):
        make_nornir(2, runner=runner).run(tasks.count_call)
    assert counter.calls() == {}


def test_unknown_option_in_configuration_fails_at_first_run(make_runner: MakeRunner, session_address: str) -> None:
    runner = make_runner(workers_per_node=1)
    with pytest.raises(RunnerSettingsError, match="unknown option") as caught:
        _run(runner, _runner_config(colour="blue"))
    assert (caught.value.field, caught.value.source) == ("colour", "config")


def test_code_address_beats_configuration_and_environment(
    make_runner: MakeRunner, session_address: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RAY_ADDRESS", UNUSED_ADDRESS)
    runner = make_runner(address=session_address, workers_per_node=1)
    _run(runner, _runner_config(address=OTHER_ADDRESS))
    assert runner.settings is not None
    assert (runner.settings.address, runner.settings.sources["address"]) == (session_address, "code")


def test_configuration_address_beats_environment(
    make_runner: MakeRunner, session_address: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RAY_ADDRESS", OTHER_ADDRESS)
    runner = make_runner(workers_per_node=1)
    _run(runner, _runner_config(address=session_address))
    assert runner.settings is not None
    assert (runner.settings.address, runner.settings.sources["address"]) == (session_address, "config")


def test_environment_address_beats_default(
    make_runner: MakeRunner, session_address: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RAY_ADDRESS", session_address)
    runner = make_runner(workers_per_node=1)
    _run(runner)
    assert runner.settings is not None
    assert (runner.settings.address, runner.settings.sources["address"]) == (session_address, "env")
    assert runner.settings.role == "worker"


def test_address_defaults_to_none_and_role_both(make_runner: MakeRunner, session_address: str) -> None:
    runner = make_runner(workers_per_node=1)
    _run(runner)
    assert runner.settings is not None
    assert (runner.settings.address, runner.settings.role) == (None, "both")
    assert runner.settings.sources["address"] == "default"


def test_workers_per_node_code_beats_configuration(make_runner: MakeRunner, session_address: str) -> None:
    runner = make_runner(workers_per_node=1)
    _run(runner, _runner_config(workers_per_node=2))
    assert runner.settings is not None
    assert (runner.settings.workers_per_node, runner.settings.sources["workers_per_node"]) == (1, "code")
    assert len(runner.worker_ids) == 1


def test_workers_per_node_configuration_beats_default(make_runner: MakeRunner, session_address: str) -> None:
    runner = make_runner()
    _run(runner, _runner_config(workers_per_node=2))
    assert runner.settings is not None
    assert (runner.settings.workers_per_node, runner.settings.sources["workers_per_node"]) == (2, "config")
    assert len(runner.worker_ids) == 2


def test_workers_per_node_default(make_runner: MakeRunner, session_address: str) -> None:
    runner = make_runner()
    _run(runner)
    assert runner.settings is not None
    assert (runner.settings.workers_per_node, runner.settings.sources["workers_per_node"]) == (4, "default")


@pytest.mark.parametrize("role", ["server", "worker"])
def test_ray_initialized_with_another_address_is_a_settings_error(
    make_runner: MakeRunner, session_address: str, session_counter: None, role: str
) -> None:
    runner = make_runner(address=OTHER_ADDRESS, role=role, workers_per_node=1)
    with pytest.raises(RunnerSettingsError, match="already initialized") as caught:
        make_nornir(2, runner=runner).run(tasks.count_call)
    assert caught.value.field == "address"
    assert OTHER_ADDRESS in str(caught.value)
    assert session_address in str(caught.value)
    assert counter.calls() == {}
    assert ray.is_initialized()


def test_options_of_a_runner_built_from_the_configuration_come_from_the_configuration(
    session_address: str,
) -> None:
    """When `InitNornir` builds the runner from `runner.options`, the settings name `config` as their source."""
    from nornir.core.configuration import Config
    from nornir.init_nornir import load_runner

    config = _runner_config(workers_per_node=1)
    runner = load_runner(Config.from_dict(**config))
    assert isinstance(runner, RayRunner)
    try:
        _run(runner, config)
        assert runner.settings is not None
        assert runner.settings.sources["workers_per_node"] == "config"
    finally:
        runner.close()
