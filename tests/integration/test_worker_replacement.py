"""A worker with too many abandoned calls is replaced at the start of a later run, never during one.

FR-016, FR-019; spec edge cases; research R7. Sync calls blocked past their host's deadline
are abandoned and keep running on the worker. When a worker holds more of them than
`max_abandoned_calls`, the next run replaces it before any host starts, and its hosts open new
sessions. A worker that still serves a run in progress is kept until a later run.
"""

from __future__ import annotations

import time

import pytest
from nornir.core import Nornir
from nornir.core.exceptions import TaskTimeoutError
from nornir.core.run import RunOptions
from sim import counter, tasks
from sim.inventory import host_dicts, make_nornir

from nornir_ray import RayRunner

from .conftest import MakeRunner

pytestmark = pytest.mark.usefixtures("session_counter")

HOSTS = 3
DEADLINE = RunOptions(per_host_timeout=1)


def _workers(nr: Nornir) -> dict[str, str]:
    # `on_failed=True`: Nornir skips the hosts that failed in an earlier run otherwise.
    result = nr.run(tasks.report_worker, on_failed=True)
    assert not result.failed, {name: hosts[0].exception for name, hosts in result.items()}
    return {name: hosts[0].result for name, hosts in result.items()}


def _abandoned(runner: RayRunner) -> list[int]:
    pool = runner._pool  # the test reads the workers' status
    assert pool is not None
    return [status.abandoned_running for status in pool.statuses().values()]


def _wait_abandoned(runner: RayRunner, expected: list[int], within: float = 5.0) -> None:
    """Wait until the workers count `expected` abandoned calls: the relays send `abandon` after the run returns."""
    deadline = time.monotonic() + within
    while _abandoned(runner) != expected and time.monotonic() < deadline:
        time.sleep(0.05)
    assert _abandoned(runner) == expected


def _abandon(nr: Nornir, hosts: list[str]) -> None:
    """Run a task that blocks on `hosts` past their deadline, so their calls are abandoned."""
    result = nr.submit(tasks.session_then_block, block_hosts=hosts, seconds=60.0, run_options=DEADLINE).result(
        timeout=30
    )
    assert result.failed_hosts.keys() == set(hosts)
    for host in hosts:
        assert isinstance(result[host][0].exception, TaskTimeoutError)


def test_worker_past_the_abandoned_call_limit_is_replaced_at_the_next_run(make_runner: MakeRunner) -> None:
    runner = make_runner(workers_per_node=1, hosts_per_worker=4, max_abandoned_calls=1)
    nr = make_nornir(HOSTS, runner=runner)
    workers_before = _workers(nr)
    assert len(set(workers_before.values())) == 1

    _abandon(nr, ["host0000", "host0001"])
    # The run in progress kept the worker: it still counts both abandoned calls.
    _wait_abandoned(runner, [2])

    workers_after = _workers(nr)
    assert len(workers_after) == HOSTS
    assert len(set(workers_after.values())) == 1
    assert set(workers_after.values()).isdisjoint(workers_before.values())
    assert _abandoned(runner) == [0]
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 2)


def test_worker_serving_a_run_in_progress_is_kept_until_a_later_run(make_runner: MakeRunner) -> None:
    runner = make_runner(workers_per_node=1, hosts_per_worker=4, max_abandoned_calls=0)
    nr = make_nornir(HOSTS, runner=runner)
    workers_before = _workers(nr)

    # A run in progress on the worker, started before the worker passes its limit.
    in_progress = nr.filter(name="host0001").submit(tasks.block, seconds=6.0)
    _abandon(nr.filter(name="host0000"), ["host0000"])
    _wait_abandoned(runner, [1])

    assert _workers(nr.filter(name="host0002")) == {"host0002": workers_before["host0002"]}
    assert not in_progress.done
    assert not in_progress.result(timeout=30).failed

    replaced = _workers(nr.filter(name="host0002"))
    assert replaced["host0002"] != workers_before["host0002"]
    assert _abandoned(runner) == [0]
