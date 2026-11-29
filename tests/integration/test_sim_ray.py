"""Checks of the simulation helpers on the session Ray: counter, connections, workers, subprocess."""

from __future__ import annotations

import asyncio

import pytest
import ray
from nornir.plugins.runners import AsyncioRunner, ThreadedRunner
from sim import counter, tasks
from sim.compare import RecordingProcessor, assert_same_aggregated, assert_same_processor_events
from sim.inventory import make_nornir

pytestmark = pytest.mark.usefixtures("session_counter")


def test_sync_sessions_are_counted_reused_and_reopened_when_broken() -> None:
    nr = make_nornir(3).with_runner(ThreadedRunner())
    first = nr.run(tasks.use_connection)
    assert not first.failed
    assert counter.opens() == {"host0000": 1, "host0001": 1, "host0002": 1}

    nr.run(tasks.use_connection)
    assert counter.opens() == {"host0000": 1, "host0001": 1, "host0002": 1}

    counter.mark_broken("host0001")
    nr.run(tasks.use_connection)
    assert counter.opens() == {"host0000": 1, "host0001": 2, "host0002": 1}
    assert counter.closes() == {"host0001": 1}


def test_async_sessions_are_counted_reused_and_reopened_when_broken() -> None:
    nr = make_nornir(2).with_runner(AsyncioRunner())

    async def scenario() -> None:
        first = await nr.arun(tasks.ause_connection)
        assert not first.failed, first["host0000"][0].result
        await nr.arun(tasks.ause_connection)
        assert counter.opens() == {"host0000": 1, "host0001": 1}
        counter.mark_broken("host0000")
        await nr.arun(tasks.ause_connection)

    asyncio.run(scenario())
    assert counter.opens() == {"host0000": 2, "host0001": 1}


def test_calls_are_counted_per_host() -> None:
    nr = make_nornir(2).with_runner(ThreadedRunner())
    result = nr.run(tasks.count_call, fail_hosts={"host0001"})
    assert result.failed_hosts.keys() == {"host0001"}
    assert counter.calls("count_call") == {"host0000": 1, "host0001": 1}


def test_async_tasks_compare_equal_between_identical_runs() -> None:
    first, second = RecordingProcessor(), RecordingProcessor()

    async def scenario() -> tuple:
        one = await make_nornir(3, runner=AsyncioRunner(), processors=[first]).arun(tasks.awith_subtasks)
        two = await make_nornir(3, runner=AsyncioRunner(), processors=[second]).arun(tasks.awith_subtasks)
        return one, two

    one, two = asyncio.run(scenario())
    assert not one.failed
    assert_same_aggregated(one, two)
    assert_same_processor_events(first, second)


@ray.remote(num_cpus=0)
def _run_in_worker() -> dict[str, object]:
    from sim import tasks as worker_tasks
    from sim.inventory import make_nornir as worker_make_nornir

    nr = worker_make_nornir(2).with_runner(ThreadedRunner())
    result = nr.run(worker_tasks.use_connection)
    return {host: multi[0].result for host, multi in result.items()}


def test_ray_worker_loads_the_simulated_plugins_and_reaches_the_counter() -> None:
    results = ray.get(_run_in_worker.remote())
    assert results == {"host0000": "host0000: show version", "host0001": "host0001: show version"}
    assert counter.opens() == {"host0000": 1, "host0001": 1}


def test_subprocess_sees_the_simulated_plugins(run_script) -> None:
    completed = run_script(
        "from importlib.metadata import entry_points\n"
        "import sim.tasks\n"
        "print(sorted(e.name for e in entry_points(group='nornir.plugins.connections')))\n"
    )
    assert completed.returncode == 0, completed.stderr
    assert "'sim'" in completed.stdout
