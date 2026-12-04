"""Operations give the same outcome on `RayRunner` as on the Nornir runners (spec story 2, scenarios 2 and 3).

Nornir selects each host's task and builds its input on the driver; the worker runs the task
it finds in its own `OperationRegistry`, which holds only the tasks advertised through entry
points; the output check runs on the driver (research R2). A task registered only at runtime
in the test process fails its hosts with `OperationTaskNotOnWorkerError` (FR-003).
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest
from nornir.core import Nornir
from nornir.core.exceptions import (
    AsyncTaskOnSyncRunError,
    OperationInputError,
    OperationNotRegisteredError,
    OperationOutputError,
    SyncTaskOnAsyncRunError,
)
from nornir.core.inventory import Host
from nornir.core.operations import OperationRegistry
from nornir.core.task import AggregatedResult, Task
from nornir.plugins.runners import AsyncioRunner, ThreadedRunner
from sim import operations
from sim.compare import RecordingProcessor, assert_same_aggregated, assert_same_processor_events
from sim.inventory import make_nornir
from sim.operations import ASYNC_PLATFORM, CONNECTION, OPERATION, SYNC_PLATFORM, ShowInput, ShowOutput

from nornir_ray import RayRunner
from nornir_ray.errors import OperationTaskNotOnWorkerError

RUNTIME_PLATFORM = "runtimeos"

#: One host per selection case: the sync task, the async task, a platform with no task, and no platform.
MIXED_HOSTS: dict[str, dict[str, Any]] = {
    "sync-host": {"hostname": "sync-host", "platform": SYNC_PLATFORM},
    "async-host": {"hostname": "async-host", "platform": ASYNC_PLATFORM},
    "unknown-host": {"hostname": "unknown-host", "platform": "unknownos"},
    "bare-host": {"hostname": "bare-host"},
}


def _hosts(platform: str, count: int = 3) -> dict[str, dict[str, Any]]:
    return {f"{platform}-{index}": {"hostname": f"{platform}-{index}", "platform": platform} for index in range(count)}


def _per_host_input(host: Host) -> ShowInput:
    """Build a different input per host, and fail for the host named `*-1`."""
    if host.name.endswith("-1"):
        msg = f"no input for {host.name}"
        raise ValueError(msg)
    return ShowInput(command=f"show {host.name}")


def run_operation(nr: Nornir, params: Any = None) -> AggregatedResult:
    """Run `sim_show` with `nr.run_operation` and return the result of the whole run."""
    with nr.run_operation(OPERATION, params, connection=CONNECTION) as stream:
        return stream.result()


async def arun_operation(nr: Nornir, params: Any = None) -> AggregatedResult:
    """Run `sim_show` with `nr.arun_operation` and return the result of the whole run."""
    async with nr.arun_operation(OPERATION, params, connection=CONNECTION) as stream:
        return await stream.result()


@pytest.fixture(scope="module")
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    runner = RayRunner(workers_per_node=2)
    yield runner
    runner.close()


def _run_both(hosts: dict[str, dict[str, Any]], ray_runner: RayRunner, params: Any) -> tuple[AggregatedResult, ...]:
    threaded_events = RecordingProcessor()
    ray_events = RecordingProcessor()
    expected = run_operation(make_nornir(hosts=hosts, runner=ThreadedRunner(), processors=[threaded_events]), params)
    actual = run_operation(make_nornir(hosts=hosts, runner=ray_runner, processors=[ray_events]), params)
    assert_same_aggregated(expected, actual)
    assert_same_processor_events(threaded_events, ray_events)
    return expected, actual


def _arun_both(hosts: dict[str, dict[str, Any]], ray_runner: RayRunner, params: Any) -> tuple[AggregatedResult, ...]:
    asyncio_events = RecordingProcessor()
    ray_events = RecordingProcessor()

    async def scenario() -> tuple[AggregatedResult, AggregatedResult]:
        expected = await arun_operation(
            make_nornir(hosts=hosts, runner=AsyncioRunner(), processors=[asyncio_events]), params
        )
        actual = await arun_operation(make_nornir(hosts=hosts, runner=ray_runner, processors=[ray_events]), params)
        return expected, actual

    expected, actual = asyncio.run(scenario())
    assert_same_aggregated(expected, actual)
    assert_same_processor_events(asyncio_events, ray_events)
    return expected, actual


def _exception_types(result: AggregatedResult) -> dict[str, type[BaseException] | None]:
    return {host: None if multi[0].exception is None else type(multi[0].exception) for host, multi in result.items()}


# Selected task, input and output check


def test_run_operation_matches_threaded_runner(ray_runner: RayRunner) -> None:
    _, actual = _run_both(_hosts(SYNC_PLATFORM), ray_runner, {"command": "show clock"})
    assert not actual.failed
    for host, multi in actual.items():
        assert multi[0].result == ShowOutput(text=f"{host}: show clock", platform=SYNC_PLATFORM)


def test_arun_operation_matches_asyncio_runner(ray_runner: RayRunner) -> None:
    _, actual = _arun_both(_hosts(ASYNC_PLATFORM), ray_runner, {"command": "show clock"})
    assert not actual.failed
    for host, multi in actual.items():
        assert multi[0].result == ShowOutput(text=f"{host}: show clock", platform=ASYNC_PLATFORM)


def test_per_host_input_is_built_on_the_driver(ray_runner: RayRunner) -> None:
    # The callable is a local function of this module: it is never sent to a worker.
    _, actual = _run_both(_hosts(SYNC_PLATFORM), ray_runner, _per_host_input)
    assert actual[f"{SYNC_PLATFORM}-0"][0].result.text == f"{SYNC_PLATFORM}-0: show {SYNC_PLATFORM}-0"
    assert isinstance(actual[f"{SYNC_PLATFORM}-1"][0].exception, OperationInputError)


def test_async_per_host_input_is_built_on_the_driver(ray_runner: RayRunner) -> None:
    async def per_host_input(host: Host) -> ShowInput:
        await asyncio.sleep(0)
        return _per_host_input(host)

    _, actual = _arun_both(_hosts(ASYNC_PLATFORM), ray_runner, per_host_input)
    assert actual[f"{ASYNC_PLATFORM}-0"][0].result.text == f"{ASYNC_PLATFORM}-0: show {ASYNC_PLATFORM}-0"
    assert isinstance(actual[f"{ASYNC_PLATFORM}-1"][0].exception, OperationInputError)


def test_output_check_replaces_a_wrong_output_on_the_sync_path(ray_runner: RayRunner) -> None:
    _, actual = _run_both(_hosts(SYNC_PLATFORM), ray_runner, ShowInput(bad_output=True))
    assert set(_exception_types(actual).values()) == {OperationOutputError}


def test_output_check_replaces_a_wrong_output_on_the_async_path(ray_runner: RayRunner) -> None:
    _, actual = _arun_both(_hosts(ASYNC_PLATFORM), ray_runner, ShowInput(bad_output=True))
    assert set(_exception_types(actual).values()) == {OperationOutputError}


# Selection errors


def test_selection_errors_are_recorded_as_with_threaded_runner(ray_runner: RayRunner) -> None:
    _, actual = _run_both(MIXED_HOSTS, ray_runner, None)
    assert _exception_types(actual) == {
        "sync-host": None,
        "async-host": AsyncTaskOnSyncRunError,
        "unknown-host": OperationNotRegisteredError,
        "bare-host": OperationNotRegisteredError,
    }


def test_selection_errors_are_recorded_as_with_asyncio_runner(ray_runner: RayRunner) -> None:
    _, actual = _arun_both(MIXED_HOSTS, ray_runner, None)
    assert _exception_types(actual) == {
        "sync-host": SyncTaskOnAsyncRunError,
        "async-host": None,
        "unknown-host": OperationNotRegisteredError,
        "bare-host": OperationNotRegisteredError,
    }


# Tasks the workers do not have


def runtime_show(task: Task, params: ShowInput) -> ShowOutput:
    """A task registered only in the test process, with `OperationRegistry.register`."""
    return ShowOutput(text=task.host.name, platform=RUNTIME_PLATFORM)


async def aruntime_show(task: Task, params: ShowInput) -> ShowOutput:
    """Async `runtime_show`."""
    return ShowOutput(text=task.host.name, platform=RUNTIME_PLATFORM)


@pytest.fixture
def runtime_registration() -> Iterator[None]:
    """Register `runtime_show` for a platform that no entry point covers, then remove it."""
    OperationRegistry.register(operation=OPERATION, platform=RUNTIME_PLATFORM, connection=CONNECTION, task=runtime_show)
    yield
    OperationRegistry.deregister(operation=OPERATION, platform=RUNTIME_PLATFORM, connection=CONNECTION)


@pytest.fixture
def async_runtime_registration() -> Iterator[None]:
    OperationRegistry.register(
        operation=OPERATION, platform=RUNTIME_PLATFORM, connection=CONNECTION, task=aruntime_show
    )
    yield
    OperationRegistry.deregister(operation=OPERATION, platform=RUNTIME_PLATFORM, connection=CONNECTION)


@pytest.fixture
def replaced_registration() -> Iterator[None]:
    """Replace the sync task of `simos` in the test process only, then put the original back."""
    OperationRegistry.register(
        operation=OPERATION, platform=SYNC_PLATFORM, connection=CONNECTION, task=runtime_show, replace=True
    )
    yield
    OperationRegistry.register(
        operation=OPERATION, platform=SYNC_PLATFORM, connection=CONNECTION, task=operations.show, replace=True
    )


def _assert_not_on_worker(result: AggregatedResult, hosts: list[str], platform: str) -> None:
    for host in hosts:
        multi = result[host]
        assert multi.failed
        error = multi[0].exception
        assert isinstance(error, OperationTaskNotOnWorkerError)
        assert error.operation == OPERATION
        assert error.platform == platform
        assert error.connection == CONNECTION
        assert error.host == host
        assert "entry point" in str(error)


@pytest.mark.usefixtures("runtime_registration")
def test_task_registered_only_at_runtime_fails_with_a_clear_error(ray_runner: RayRunner) -> None:
    hosts = {**_hosts(RUNTIME_PLATFORM, 2), **_hosts(SYNC_PLATFORM, 1)}
    # The built-in runner runs the task in the test process, where it is registered.
    expected = run_operation(make_nornir(hosts=hosts, runner=ThreadedRunner()))
    assert not expected.failed

    actual = run_operation(make_nornir(hosts=hosts, runner=ray_runner))

    _assert_not_on_worker(actual, [f"{RUNTIME_PLATFORM}-0", f"{RUNTIME_PLATFORM}-1"], RUNTIME_PLATFORM)
    assert not actual[f"{SYNC_PLATFORM}-0"].failed


@pytest.mark.usefixtures("async_runtime_registration")
def test_async_task_registered_only_at_runtime_fails_with_a_clear_error(ray_runner: RayRunner) -> None:
    hosts = _hosts(RUNTIME_PLATFORM, 2)
    actual = asyncio.run(arun_operation(make_nornir(hosts=hosts, runner=ray_runner)))
    _assert_not_on_worker(actual, list(hosts), RUNTIME_PLATFORM)


@pytest.mark.usefixtures("replaced_registration")
def test_task_replaced_at_runtime_fails_with_a_clear_error(ray_runner: RayRunner) -> None:
    hosts = _hosts(SYNC_PLATFORM, 2)
    actual = run_operation(make_nornir(hosts=hosts, runner=ray_runner))
    _assert_not_on_worker(actual, list(hosts), SYNC_PLATFORM)
