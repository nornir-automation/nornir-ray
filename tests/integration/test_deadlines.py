"""A host past its deadline fails with Nornir's `TaskTimeoutError`; the other hosts are not affected.

Spec story 5, scenarios 4 and 6; FR-019; research R7. A sync call blocked past the host's
deadline is abandoned: the host fails after about the deadline, its later output is not
recorded, and only that host opens a new session at the next run. An async call past its
deadline stops at the call it awaits and keeps its session. A deadline for the whole run
gives the same records as with `ThreadedRunner`.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable

import pytest
from nornir.core.exceptions import TaskTimeoutError
from nornir.core.task import AggregatedResult
from nornir.plugins.runners import ThreadedRunner
from sim import counter, tasks
from sim.compare import assert_same_aggregated
from sim.inventory import host_dicts, make_nornir

from .conftest import MakeRunner

pytestmark = pytest.mark.usefixtures("session_counter")

HOSTS = 3
BLOCKED = "host0001"
POOL = {"workers_per_node": 1, "hosts_per_worker": 4}


def _assert_only_blocked_host_timed_out(result: AggregatedResult) -> None:
    assert result.failed_hosts.keys() == {BLOCKED}
    error = result[BLOCKED][0].exception
    assert isinstance(error, TaskTimeoutError), repr(error)
    assert error.scope == "host"
    assert len(result[BLOCKED]) == 1
    for name in set(result) - {BLOCKED}:
        assert result[name][0].result == "on time"


def _wait_for(condition: Callable[[], bool], within: float) -> bool:
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.1)
    return False


def test_blocked_sync_host_times_out_and_only_its_session_reopens(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(per_host_timeout=1, **POOL))
    assert not nr.run(tasks.session_then_block).failed
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)

    started = time.monotonic()
    result = nr.run(tasks.session_then_block, block_hosts=[BLOCKED], seconds=4.0)
    elapsed = time.monotonic() - started

    assert elapsed < 3, elapsed
    _assert_only_blocked_host_timed_out(result)

    # The next run opens a new session for the blocked host only, while its old call still blocks.
    # `on_failed=True`: Nornir skips the hosts that failed in an earlier run otherwise.
    after = nr.run(tasks.session_then_block, on_failed=True)
    assert not after.failed
    assert len(after) == HOSTS
    expected = dict.fromkeys(host_dicts(HOSTS), 1)
    expected[BLOCKED] = 2
    assert counter.opens() == expected

    # Once the abandoned call returns, its old session is closed and its output is not recorded.
    assert _wait_for(lambda: counter.closes() == {BLOCKED: 1}, within=10), counter.closes()
    _assert_only_blocked_host_timed_out(result)


def test_async_host_past_its_deadline_times_out_and_keeps_its_session(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(per_host_timeout=1, **POOL))
    assert not asyncio.run(nr.arun(tasks.asession_then_block)).failed
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)

    started = time.monotonic()
    result = asyncio.run(nr.arun(tasks.asession_then_block, block_hosts=[BLOCKED], seconds=10.0))
    elapsed = time.monotonic() - started

    assert elapsed < 4, elapsed
    _assert_only_blocked_host_timed_out(result)

    after = asyncio.run(nr.arun(tasks.asession_then_block, on_failed=True))
    assert not after.failed
    assert len(after) == HOSTS
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)
    assert counter.closes() == {}


def test_run_deadline_gives_the_same_records_as_threaded_runner(make_runner: MakeRunner) -> None:
    # One host at a time: the first host runs past the run deadline, the others never start.
    expected = make_nornir(HOSTS, runner=ThreadedRunner(num_workers=1, timeout=1)).run(
        tasks.checkpoint_loop, iterations=100, interval=0.05
    )
    actual = make_nornir(HOSTS, runner=make_runner(workers_per_node=1, hosts_per_worker=1, timeout=1)).run(
        tasks.checkpoint_loop, iterations=100, interval=0.05
    )

    assert_same_aggregated(expected, actual)
    for name, host_results in actual.items():
        error = host_results[0].exception
        assert isinstance(error, TaskTimeoutError), (name, error)
        assert error.scope == "run"
