"""Async tasks give the same outcome on `RayRunner` as on `AsyncioRunner` (spec story 2, scenario 1).

Each case runs one simulated async task over the same hosts with `AsyncioRunner` and with one
`RayRunner` shared by the module, then compares host by host the results, the partial results
and the processor events (research R16). `nr.astream` and `nr.asubmit` are compared the same
way. A last test shows that one worker runs sync and async calls at the same time, within
`hosts_per_worker` (FR-002, FR-004, FR-012).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from nornir.core.task import AggregatedResult, PartialResult, Result
from nornir.plugins.runners import AsyncioRunner
from sim import tasks
from sim.compare import RecordingProcessor, assert_same_aggregated, assert_same_events, assert_same_processor_events
from sim.inventory import make_nornir

from nornir_ray import RayRunner
from nornir_ray.errors import RemoteTaskError

HOSTS = 4
FAIL_HOSTS = frozenset({"host0001", "host0003"})

CASES: list[tuple[str, Callable[..., Any], dict[str, Any]]] = [
    ("value", tasks.areturn_value, {}),
    ("value-with-attributes", tasks.achanged_value, {}),
    ("failure-on-some-hosts", tasks.afail, {"fail_hosts": FAIL_HOSTS}),
    ("partial-results", tasks.areport_progress, {"steps": 3}),
    ("partial-results-then-failure", tasks.areport_progress, {"steps": 2, "fail_hosts": FAIL_HOSTS}),
    ("subtasks", tasks.awith_subtasks, {"count": 2}),
    ("subtasks-then-failure", tasks.awith_subtasks, {"count": 1, "fail_hosts": FAIL_HOSTS}),
    ("failing-subtask", tasks.afailing_subtask, {}),
    ("nested-subtasks", tasks.anested_subtasks, {}),
    ("checkpoints", tasks.acheckpoint_loop, {"iterations": 3}),
    ("concurrent-subtasks", tasks.aconcurrent_subtasks, {}),
]
IDS = [case[0] for case in CASES]
PARAMS = [(task, params) for _, task, params in CASES]

STREAMED = {"value", "partial-results", "partial-results-then-failure", "subtasks", "nested-subtasks"}
STREAM_CASES = [case for case in CASES if case[0] in STREAMED]
STREAM_IDS = [case[0] for case in STREAM_CASES]
STREAM_PARAMS = [(task, params) for _, task, params in STREAM_CASES]


@pytest.fixture(scope="module")
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    """One `RayRunner` with the default settings, shared by the cases of this module."""
    runner = RayRunner()
    yield runner
    runner.close()


@pytest.mark.parametrize(("task", "params"), PARAMS, ids=IDS)
def test_async_task_matches_asyncio_runner(
    ray_runner: RayRunner, task: Callable[..., Any], params: dict[str, Any]
) -> None:
    asyncio_events = RecordingProcessor()
    ray_events = RecordingProcessor()

    async def scenario() -> tuple[AggregatedResult, AggregatedResult]:
        expected = await make_nornir(HOSTS, runner=AsyncioRunner(), processors=[asyncio_events]).arun(task, **params)
        actual = await make_nornir(HOSTS, runner=ray_runner, processors=[ray_events]).arun(task, **params)
        return expected, actual

    expected, actual = asyncio.run(scenario())

    assert_same_aggregated(expected, actual)
    assert_same_processor_events(asyncio_events, ray_events)


@pytest.mark.parametrize(("task", "params"), STREAM_PARAMS, ids=STREAM_IDS)
def test_astream_events_match_asyncio_runner(
    ray_runner: RayRunner, task: Callable[..., Any], params: dict[str, Any]
) -> None:
    async def collect(runner: Any) -> tuple[list[PartialResult | Result], AggregatedResult]:
        async with make_nornir(HOSTS, runner=runner).astream(task, **params) as stream:
            events = [event async for event in stream]
            return events, await stream.result()

    async def scenario() -> tuple[Any, Any]:
        return await collect(AsyncioRunner()), await collect(ray_runner)

    (expected, expected_result), (actual, actual_result) = asyncio.run(scenario())

    assert_same_events(expected, actual)
    assert_same_aggregated(expected_result, actual_result)


@pytest.mark.parametrize(("task", "params"), STREAM_PARAMS, ids=STREAM_IDS)
def test_asubmit_events_match_asyncio_runner(
    ray_runner: RayRunner, task: Callable[..., Any], params: dict[str, Any]
) -> None:
    async def collect(runner: Any) -> tuple[list[PartialResult | Result], AggregatedResult]:
        handle = await make_nornir(HOSTS, runner=runner).asubmit(task, **params)
        events = [event async for event in handle.events()]
        return events, await handle.result()

    async def scenario() -> tuple[Any, Any]:
        return await collect(AsyncioRunner()), await collect(ray_runner)

    (expected, expected_result), (actual, actual_result) = asyncio.run(scenario())

    assert_same_events(expected, actual)
    assert_same_aggregated(expected_result, actual_result)


def test_async_unpicklable_exception_arrives_as_remote_task_error(ray_runner: RayRunner) -> None:
    # Research R11: an exception that cannot travel is replaced, keeping its type name and message.
    result = asyncio.run(make_nornir(1, runner=ray_runner).arun(tasks.araise_unpicklable))
    error = result["host0000"][0].exception
    assert isinstance(error, RemoteTaskError)
    assert "sim.tasks.UnpicklableError" in str(error)
    assert "cannot pickle me on host0000" in str(error)


SECONDS = 1.0


def test_a_worker_runs_sync_and_async_calls_at_once_within_hosts_per_worker(ray_session: None) -> None:
    runner = RayRunner(workers_per_node=1, hosts_per_worker=2)
    try:
        # Start the worker first, so its start time is not measured.
        make_nornir(1, runner=runner).run(tasks.return_value)
        assert len(runner.worker_ids) == 1

        async def run_both(sync_hosts: int) -> float:
            sync_nr = make_nornir(sync_hosts, runner=runner)
            async_nr = make_nornir(hosts={"async-host": {"hostname": "async-host"}}, runner=runner)
            started = time.monotonic()
            sync_result, async_result = await asyncio.gather(
                asyncio.to_thread(sync_nr.run, tasks.block, seconds=SECONDS),
                async_nr.arun(tasks.ablock, seconds=SECONDS),
            )
            elapsed = time.monotonic() - started
            assert not sync_result.failed
            assert not async_result.failed
            return elapsed

        # One sync and one async call fit in the worker's two places: they run together.
        together = asyncio.run(run_both(sync_hosts=1))
        # Two sync and one async call do not fit: one of them waits for a free place.
        queued = asyncio.run(run_both(sync_hosts=2))
    finally:
        runner.close()

    assert together < 1.8 * SECONDS
    assert queued >= 2 * SECONDS
