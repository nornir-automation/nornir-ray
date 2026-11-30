"""Device sessions stay open between runs in one process (spec story 3; FR-013, FR-014).

Each test runs simulated tasks that open a session through the simulated connection plugin,
then reads from `SessionCounter` how many sessions each host opened and closed (research R16).
The runners of a test share one worker pool when their pool settings are equal (research R15),
so the sessions of the first run serve the later ones.
"""

from __future__ import annotations

import asyncio

import pytest
from nornir.core import Nornir
from nornir.core.task import AggregatedResult
from sim import counter, tasks
from sim.inventory import host_dicts, make_nornir

from nornir_ray import RayRunner

from .conftest import MakeRunner

pytestmark = pytest.mark.usefixtures("session_counter")

HOSTS = 6
POOL = {"workers_per_node": 2, "hosts_per_worker": 4}


def _assert_no_failure(result: AggregatedResult) -> None:
    assert not result.failed, {name: hosts[0].exception for name, hosts in result.items()}


def test_a_second_run_opens_no_session(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))

    _assert_no_failure(nr.run(tasks.use_connection))
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)

    _assert_no_failure(nr.run(tasks.use_connection))
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)
    assert counter.closes() == {}


def test_a_second_async_run_opens_no_session(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))

    _assert_no_failure(asyncio.run(nr.arun(tasks.ause_connection)))
    _assert_no_failure(asyncio.run(nr.arun(tasks.ause_connection)))
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)


def test_a_broken_session_reopens_only_that_host(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))
    _assert_no_failure(nr.run(tasks.use_connection))

    counter.mark_broken("host0001")
    _assert_no_failure(nr.run(tasks.use_connection))

    expected = dict.fromkeys(host_dicts(HOSTS), 1)
    expected["host0001"] = 2
    assert counter.opens() == expected
    assert counter.closes() == {"host0001": 1}


def _changed_inventory() -> dict[str, dict[str, object]]:
    hosts = host_dicts(HOSTS)
    hosts["host0002"]["data"] = {"changed": True}
    return hosts


def test_changed_inventory_data_reopens_only_that_host_and_closes_its_old_session(make_runner: MakeRunner) -> None:
    runner = make_runner(**POOL)
    _assert_no_failure(make_nornir(HOSTS, runner=runner).run(tasks.use_connection))

    _assert_no_failure(make_nornir(hosts=_changed_inventory(), runner=runner).run(tasks.use_connection))

    expected = dict.fromkeys(host_dicts(HOSTS), 1)
    expected["host0002"] = 2
    assert counter.opens() == expected
    assert counter.closes() == {"host0002": 1}


def test_changed_inventory_data_closes_the_old_async_session(make_runner: MakeRunner) -> None:
    runner = make_runner(**POOL)
    _assert_no_failure(asyncio.run(make_nornir(HOSTS, runner=runner).arun(tasks.ause_connection)))

    changed = make_nornir(hosts=_changed_inventory(), runner=runner)
    _assert_no_failure(asyncio.run(changed.arun(tasks.ause_connection)))

    expected = dict.fromkeys(host_dicts(HOSTS), 1)
    expected["host0002"] = 2
    assert counter.opens() == expected
    assert counter.closes() == {"host0002": 1}


def _workers_by_host(result: AggregatedResult) -> dict[str, str]:
    return {name: hosts[0].result for name, hosts in result.items()}


def test_each_host_keeps_its_worker_across_runs(make_runner: MakeRunner) -> None:
    runner = make_runner(**POOL)
    nr = make_nornir(20, runner=runner)

    first = nr.run(tasks.report_worker)
    worker_ids = runner.worker_ids
    second = nr.run(tasks.report_worker)

    _assert_no_failure(first)
    _assert_no_failure(second)
    assert _workers_by_host(first) == _workers_by_host(second)
    assert runner.worker_ids == worker_ids
    assert counter.opens() == dict.fromkeys(host_dicts(20), 1)


def test_a_new_runner_with_the_same_pool_settings_reuses_the_sessions(make_runner: MakeRunner) -> None:
    _assert_no_failure(make_nornir(HOSTS, runner=make_runner(**POOL)).run(tasks.use_connection))

    _assert_no_failure(make_nornir(HOSTS, runner=make_runner(**POOL)).run(tasks.use_connection))

    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)


def test_with_runner_reuses_the_sessions(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))
    _assert_no_failure(nr.run(tasks.use_connection))

    _assert_no_failure(nr.with_runner(make_runner(**POOL)).run(tasks.use_connection))

    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)


def test_a_runner_with_other_pool_settings_opens_its_own_sessions(make_runner: MakeRunner) -> None:
    _assert_no_failure(make_nornir(HOSTS, runner=make_runner(**POOL)).run(tasks.use_connection))

    other = make_runner(workers_per_node=1, hosts_per_worker=4)
    _assert_no_failure(make_nornir(HOSTS, runner=other).run(tasks.use_connection))

    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 2)


def test_the_pool_closes_its_sessions_when_its_last_runner_closes(ray_session: None) -> None:
    first = RayRunner(workers_per_node=POOL["workers_per_node"], hosts_per_worker=POOL["hosts_per_worker"])
    second = RayRunner(workers_per_node=POOL["workers_per_node"], hosts_per_worker=POOL["hosts_per_worker"])
    try:
        _assert_no_failure(make_nornir(HOSTS, runner=first).run(tasks.use_connection))
        _assert_no_failure(make_nornir(HOSTS, runner=second).run(tasks.use_connection))
        first.close()
        assert counter.closes() == {}
    finally:
        first.close()
        second.close()
    assert counter.closes() == dict.fromkeys(host_dicts(HOSTS), 1)


def test_the_number_of_workers_is_workers_per_node(make_runner: MakeRunner) -> None:
    runner = make_runner(workers_per_node=3, hosts_per_worker=2)

    result = make_nornir(60, runner=runner).run(tasks.report_worker)

    _assert_no_failure(result)
    assert len(set(_workers_by_host(result).values())) == 3
    assert len(runner.worker_ids) == 3


def _runs_in_data(nr: Nornir) -> dict[str, object]:
    return {name: host.data.get("runs") for name, host in nr.inventory.hosts.items()}


def test_a_change_to_host_data_reaches_the_driver_and_keeps_the_session(make_runner: MakeRunner) -> None:
    # As with `ThreadedRunner`, the task's change to `host.data` is in the driver's inventory
    # after the run. The worker's copy matches it, so the next run keeps the session.
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))

    first = nr.run(tasks.count_runs_in_data)
    _assert_no_failure(first)
    assert _runs_in_data(nr) == dict.fromkeys(host_dicts(HOSTS), 1)

    second = nr.run(tasks.count_runs_in_data)
    _assert_no_failure(second)
    assert _runs_in_data(nr) == dict.fromkeys(host_dicts(HOSTS), 2)
    assert {name: hosts[0].result for name, hosts in second.items()} == dict.fromkeys(host_dicts(HOSTS), 2)
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)
    assert counter.closes() == {}


def test_an_async_change_to_host_data_reaches_the_driver_and_keeps_the_session(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))

    _assert_no_failure(asyncio.run(nr.arun(tasks.acount_runs_in_data)))
    _assert_no_failure(asyncio.run(nr.arun(tasks.acount_runs_in_data)))

    assert _runs_in_data(nr) == dict.fromkeys(host_dicts(HOSTS), 2)
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)
    assert counter.closes() == {}


def test_a_driver_change_after_a_task_change_still_reopens_the_session(make_runner: MakeRunner) -> None:
    nr = make_nornir(HOSTS, runner=make_runner(**POOL))
    _assert_no_failure(nr.run(tasks.count_runs_in_data))

    nr.inventory.hosts["host0002"].data["changed"] = True
    _assert_no_failure(nr.run(tasks.count_runs_in_data))

    expected = dict.fromkeys(host_dicts(HOSTS), 1)
    expected["host0002"] = 2
    assert counter.opens() == expected
    assert counter.closes() == {"host0002": 1}
    assert _runs_in_data(nr) == dict.fromkeys(host_dicts(HOSTS), 2)
