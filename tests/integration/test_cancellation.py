"""Cancelling a run keeps workers and sessions, and records what the built-in runners record.

Spec story 5, scenario 3; FR-018; research R6. Each host opens its session, completes two
subtasks, then waits. The test cancels the run once every host has completed its subtasks:
sync hosts stop at their next checkpoint, as with `ThreadedRunner`; async hosts stop at the
call they await, as with `AsyncioRunner`. Each host's record holds the cancellation and the two
subtask results. The next run opens no new session and runs on the same worker processes.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Collection
from pathlib import Path

import pytest
from nornir.core import Nornir
from nornir.core.exceptions import TaskCancelledError
from nornir.core.task import AggregatedResult
from nornir.plugins.runners import AsyncioRunner, ThreadedRunner
from sim import counter, tasks
from sim.compare import RecordingProcessor, assert_same_aggregated, assert_same_processor_events
from sim.inventory import make_nornir

from nornir_ray.relay import CANCEL_GRACE

from .conftest import MakeRunner

pytestmark = pytest.mark.usefixtures("session_counter")

HOSTS = 3
POOL = {"workers_per_node": 1, "hosts_per_worker": 4}


def _wait_for_markers(directory: Path, hosts: Collection[str], within: float = 30.0) -> None:
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        if all((directory / host).exists() for host in hosts):
            return
        time.sleep(0.02)
    msg = f"not every host reached its wait within {within} s"
    raise AssertionError(msg)


def _cancel_when_ready(nr: Nornir, marker_dir: Path) -> AggregatedResult:
    marker_dir.mkdir()
    handle = nr.submit(tasks.subtasks_then_wait, marker_dir=str(marker_dir))
    _wait_for_markers(marker_dir, nr.inventory.hosts)
    handle.cancel()
    started = time.monotonic()
    result = handle.result(timeout=30)
    assert time.monotonic() - started < 10
    return result


async def _acancel_when_ready(nr: Nornir, marker_dir: Path) -> AggregatedResult:
    marker_dir.mkdir()
    handle = await nr.asubmit(tasks.asubtasks_then_wait, marker_dir=str(marker_dir))
    await asyncio.to_thread(_wait_for_markers, marker_dir, nr.inventory.hosts)
    handle.cancel()
    started = time.monotonic()
    result = await asyncio.wait_for(handle.result(), timeout=30)
    assert time.monotonic() - started < 10
    return result


def _workers(nr: Nornir) -> dict[str, str]:
    # `on_failed=True`: the hosts of a cancelled run count as failed, and Nornir skips them otherwise.
    result = nr.run(tasks.report_worker, on_failed=True)
    assert not result.failed, {name: hosts[0].exception for name, hosts in result.items()}
    return {name: hosts[0].result for name, hosts in result.items()}


def _assert_cancelled_after_subtasks(result: AggregatedResult) -> None:
    for name, host_results in result.items():
        assert isinstance(host_results[0].exception, TaskCancelledError), (name, host_results[0].exception)
        assert [entry.name for entry in host_results[1:]] == ["sub-0", "sub-1"]
        assert [entry.result for entry in host_results[1:]] == [0, 1]


def test_cancelled_sync_run_stops_at_checkpoints_and_keeps_workers_and_sessions(
    make_runner: MakeRunner, tmp_path: Path
) -> None:
    threaded_events = RecordingProcessor()
    expected = _cancel_when_ready(
        make_nornir(HOSTS, runner=ThreadedRunner(), processors=[threaded_events]), tmp_path / "threaded"
    )

    ray_events = RecordingProcessor()
    nr = make_nornir(HOSTS, runner=make_runner(**POOL), processors=[ray_events])
    workers_before = _workers(nr)
    opens_before = counter.opens()
    ray_events.events.clear()

    actual = _cancel_when_ready(nr, tmp_path / "ray")

    _assert_cancelled_after_subtasks(actual)
    assert_same_aggregated(expected, actual)
    assert_same_processor_events(threaded_events, ray_events)
    assert _workers(nr) == workers_before
    assert counter.opens() == opens_before


def test_cancelled_async_run_stops_at_the_awaited_call_and_keeps_workers_and_sessions(
    make_runner: MakeRunner, tmp_path: Path
) -> None:
    asyncio_events = RecordingProcessor()
    expected = asyncio.run(
        _acancel_when_ready(
            make_nornir(HOSTS, runner=AsyncioRunner(), processors=[asyncio_events]), tmp_path / "asyncio"
        )
    )

    ray_events = RecordingProcessor()
    nr = make_nornir(HOSTS, runner=make_runner(**POOL), processors=[ray_events])
    workers_before = _workers(nr)
    # Open the async sessions before the cancelled run, so the run reuses them.
    opened = asyncio.run(nr.arun(tasks.ause_connection))
    assert not opened.failed
    opens_before = counter.opens()
    ray_events.events.clear()

    actual = asyncio.run(_acancel_when_ready(nr, tmp_path / "ray"))

    _assert_cancelled_after_subtasks(actual)
    assert_same_aggregated(expected, actual)
    assert_same_processor_events(asyncio_events, ray_events)
    assert _workers(nr) == workers_before
    assert not asyncio.run(nr.arun(tasks.ause_connection, on_failed=True)).failed
    assert counter.opens() == opens_before


def test_cancelled_sync_host_without_checkpoints_is_given_up_after_the_grace_period(
    make_runner: MakeRunner, tmp_path: Path
) -> None:
    # A sync task that never reaches a checkpoint cannot stop. The driver waits `CANCEL_GRACE`
    # seconds for its final result, then gives the call up, as after a deadline.
    nr = make_nornir(1, runner=make_runner(**POOL))
    marker_dir = tmp_path / "markers"
    marker_dir.mkdir()

    handle = nr.submit(tasks.subtasks_then_sleep, marker_dir=str(marker_dir), seconds=60.0)
    _wait_for_markers(marker_dir, nr.inventory.hosts)
    started = time.monotonic()
    handle.cancel()
    result = handle.result(timeout=30)

    assert time.monotonic() - started < CANCEL_GRACE + 5
    assert isinstance(result["host0000"][0].exception, TaskCancelledError)
