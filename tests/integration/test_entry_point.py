"""Selecting the runner: entry point, `with_runner`, and checks at creation (FR-004, contracts/public-api.md)."""

from __future__ import annotations

import subprocess
import textwrap
from collections.abc import Callable

import pytest
from nornir.core.configuration import Config
from nornir.core.plugins.runners import RunnersPluginRegister
from nornir.init_nornir import load_runner
from sim import tasks
from sim.inventory import make_nornir

from nornir_ray import RayRunner, RunnerSettingsError

MakeRunner = Callable[..., RayRunner]
RunScript = Callable[..., subprocess.CompletedProcess[str]]


def test_the_entry_point_named_ray_is_ray_runner() -> None:
    RunnersPluginRegister.auto_register()
    assert RunnersPluginRegister.get_plugin("ray") is RayRunner


def test_runner_configuration_builds_a_ray_runner_with_its_options(ray_session: None) -> None:
    config = Config.from_dict(runner={"plugin": "ray", "options": {"workers_per_node": 1, "hosts_per_worker": 2}})
    runner = load_runner(config)
    try:
        assert isinstance(runner, RayRunner)
        assert runner.options == {"workers_per_node": 1, "hosts_per_worker": 2}
        result = make_nornir(3, runner=runner, config={"runner": config.runner.dict()}).run(tasks.return_value)
        assert {host: multi[0].result for host, multi in result.items()} == {
            "host0000": "host0000-ok",
            "host0001": "host0001-ok",
            "host0002": "host0002-ok",
        }
    finally:
        runner.close()


def test_with_runner_runs_on_ray(make_runner: MakeRunner) -> None:
    nr = make_nornir(2).with_runner(make_runner(workers_per_node=1))
    result = nr.run(tasks.return_value)
    assert not result.failed
    assert result["host0001"][0].result == "host0001-ok"


@pytest.mark.parametrize(
    ("options", "field"),
    [
        ({"workers_per_node": 0}, "workers_per_node"),
        ({"colour": 1}, "colour"),
        ({"role": "everything"}, "role"),
    ],
)
def test_invalid_or_unknown_options_fail_at_creation(options: dict[str, object], field: str) -> None:
    with pytest.raises(RunnerSettingsError) as caught:
        RayRunner(**options)  # ty: ignore[invalid-argument-type]
    assert caught.value.field == field
    assert caught.value.source == "code"


def test_creating_a_runner_does_not_connect_to_ray(run_script: RunScript) -> None:
    script = textwrap.dedent(
        """
        import ray
        from nornir_ray import RayRunner

        runner = RayRunner(workers_per_node=2)
        runner.close()
        print("initialized", ray.is_initialized())
        """
    )
    completed = run_script(script)
    assert completed.returncode == 0, completed.stderr
    assert "initialized False" in completed.stdout
