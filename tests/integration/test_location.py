"""Each host's top-level result names where the host ran, in its `ray` attribute.

Spec story 6; FR-023; research R13. `result[host][0].ray` is a `RunLocation` with the node
that ran the host, the host's site and the worker. Subtask results have no `ray` attribute,
and neither have the results that Nornir records without a worker result: a host past its
deadline, a host whose worker died, a host cancelled before it started. When an Operation's
output check replaces the result, the new result keeps `ray`.
"""

from __future__ import annotations

import asyncio
import os
import signal
import threading
import time
from pathlib import Path
from typing import Any

import pytest
import ray
from nornir.core.exceptions import OperationOutputError, TaskCancelledError, TaskTimeoutError
from nornir.core.task import AggregatedResult, Result
from sim import tasks
from sim.inventory import host_dicts, make_nornir
from sim.operations import ASYNC_PLATFORM, CONNECTION, OPERATION, SYNC_PLATFORM, ShowInput

from nornir_ray import RunLocation, WorkerDiedError

from .conftest import MakeRunner

POOL = {"workers_per_node": 2, "hosts_per_worker": 4}

#: One host per way of giving a site: on the host, from a group, from a parent group, from the
#: defaults, and none at all (the defaults site is overridden with `None` there).
SITE_HOSTS: dict[str, dict[str, Any]] = {
    "on-host": {"hostname": "on-host", "groups": ["paris"], "data": {"ray": {"site": "lyon"}}},
    "from-group": {"hostname": "from-group", "groups": ["paris"]},
    "from-parent": {"hostname": "from-parent", "groups": ["child"]},
    "from-defaults": {"hostname": "from-defaults"},
    "no-site": {"hostname": "no-site", "data": {"ray": {"site": None}}},
}
SITE_GROUPS: dict[str, dict[str, Any]] = {
    "paris": {"data": {"ray": {"site": "paris"}}},
    "berlin": {"data": {"ray": {"site": "berlin"}}},
    "child": {"groups": ["berlin"]},
}
SITE_DEFAULTS: dict[str, Any] = {"data": {"ray": {"site": "default-site"}}}
EXPECTED_SITES = {
    "on-host": "lyon",
    "from-group": "paris",
    "from-parent": "berlin",
    "from-defaults": "default-site",
    "no-site": None,
}


def _node_names() -> dict[str, str]:
    return {node["NodeID"]: node.get("NodeName") or node["NodeID"] for node in ray.nodes() if node.get("Alive")}


def _assert_locations(result: AggregatedResult, worker_ids: tuple[str, ...], sites: dict[str, str | None]) -> None:
    names = _node_names()
    for host, multi in result.items():
        location = getattr(multi[0], "ray", None)
        assert isinstance(location, RunLocation), (host, location)
        assert location.worker_id in worker_ids
        node_id, _, index = location.worker_id.rpartition("/")
        assert node_id == location.node_id
        assert index.isdigit()
        assert location.node_name == names[location.node_id]
        assert location.site == sites[host]


def _assert_no_location(result: Result) -> None:
    assert not hasattr(result, "ray"), result


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_each_host_result_names_its_node_site_and_worker(make_runner: MakeRunner, asynchronous: bool) -> None:
    runner = make_runner(**POOL)
    nr = make_nornir(hosts=SITE_HOSTS, groups=SITE_GROUPS, defaults=SITE_DEFAULTS, runner=runner)
    if asynchronous:
        result = asyncio.run(nr.arun(tasks.awith_subtasks, count=2))
    else:
        result = nr.run(tasks.with_subtasks, count=2)

    assert not result.failed
    _assert_locations(result, runner.worker_ids, EXPECTED_SITES)
    for multi in result.values():
        assert len(multi) > 1
        for subtask_result in multi[1:]:
            _assert_no_location(subtask_result)


def test_site_key_reads_the_site_from_another_data_key(make_runner: MakeRunner) -> None:
    hosts = {
        "with-key": {"hostname": "with-key", "data": {"location": {"dc": "x"}, "ray": {"site": "ignored"}}},
        "flat-key": {"hostname": "flat-key", "groups": ["dc"]},
        "without-key": {"hostname": "without-key", "data": {"ray": {"site": "ignored"}}},
    }
    groups = {"dc": {"data": {"location": "amsterdam"}}}
    runner = make_runner(site_key="location", **POOL)
    result = make_nornir(hosts=hosts, groups=groups, runner=runner).run(tasks.return_value, value=1)

    assert not result.failed
    _assert_locations(
        result, runner.worker_ids, {"with-key": "{'dc': 'x'}", "flat-key": "amsterdam", "without-key": None}
    )


def test_failed_task_result_from_the_worker_has_a_location(make_runner: MakeRunner) -> None:
    runner = make_runner(**POOL)
    result = make_nornir(2, runner=runner).run(tasks.fail, fail_hosts=["host0000"])

    assert result.failed_hosts.keys() == {"host0000"}
    _assert_locations(result, runner.worker_ids, dict.fromkeys(result, None))


@pytest.mark.usefixtures("session_counter")
def test_host_past_its_deadline_has_no_location(make_runner: MakeRunner) -> None:
    nr = make_nornir(2, runner=make_runner(per_host_timeout=1, **POOL))
    result = nr.run(tasks.session_then_block, block_hosts=["host0001"], seconds=3.0)

    assert isinstance(result["host0001"][0].exception, TaskTimeoutError)
    _assert_no_location(result["host0001"][0])
    assert isinstance(getattr(result["host0000"][0], "ray", None), RunLocation)


def test_host_cancelled_before_it_started_has_no_location(make_runner: MakeRunner) -> None:
    # One worker serving one host at a time: only `host0000` starts; the others wait on the
    # driver. The started host may record the worker's own final result, which then has `ray`.
    nr = make_nornir(3, runner=make_runner(workers_per_node=1, hosts_per_worker=1))
    handle = nr.submit(tasks.checkpoint_loop, iterations=1000, interval=0.01)
    time.sleep(1.0)
    handle.cancel()
    result = handle.result(timeout=30)

    assert len(result) == 3
    for multi in result.values():
        assert isinstance(multi[0].exception, TaskCancelledError), multi[0].exception
    for host in ("host0001", "host0002"):
        _assert_no_location(result[host][0])


def _kill_first_worker(pid_dir: Path, killed: list[int], within: float = 30.0) -> None:
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        files = sorted(pid_dir.glob("host*[0-9]"))
        if files:
            pid = int(files[0].read_text())
            os.kill(pid, signal.SIGKILL)
            killed.append(pid)
            return
        time.sleep(0.05)


@pytest.mark.usefixtures("session_counter")
def test_host_whose_worker_died_has_no_location(make_runner: MakeRunner, tmp_path: Path) -> None:
    runner = make_runner(**POOL)
    nr = make_nornir(4, runner=runner)
    killed: list[int] = []
    killer = threading.Thread(target=_kill_first_worker, args=(tmp_path, killed))
    killer.start()
    result = nr.run(tasks.report_pid_then_block, pid_dir=str(tmp_path), seconds=3.0)
    killer.join()
    assert killed, "no worker wrote its PID"

    assert result.failed_hosts
    for host, multi in result.items():
        if host in result.failed_hosts:
            assert isinstance(multi[0].exception, WorkerDiedError), multi[0].exception
            _assert_no_location(multi[0])
        else:
            assert isinstance(getattr(multi[0], "ray", None), RunLocation)


def _run_operation(nr: Any, params: Any, asynchronous: bool) -> AggregatedResult:
    if asynchronous:

        async def scenario() -> AggregatedResult:
            async with nr.arun_operation(OPERATION, params, connection=CONNECTION) as stream:
                return await stream.result()

        return asyncio.run(scenario())
    with nr.run_operation(OPERATION, params, connection=CONNECTION) as stream:
        return stream.result()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_operation_result_replaced_by_the_output_check_keeps_its_location(
    make_runner: MakeRunner, asynchronous: bool
) -> None:
    platform = ASYNC_PLATFORM if asynchronous else SYNC_PLATFORM
    hosts = host_dicts(2, platform=platform, data={"ray": {"site": "rack1"}})
    runner = make_runner(**POOL)
    nr = make_nornir(hosts=hosts, runner=runner)

    good = _run_operation(nr, ShowInput(), asynchronous)
    assert not good.failed
    _assert_locations(good, runner.worker_ids, dict.fromkeys(hosts, "rack1"))

    bad = _run_operation(nr, ShowInput(bad_output=True), asynchronous)
    for multi in bad.values():
        assert isinstance(multi[0].exception, OperationOutputError)
    _assert_locations(bad, runner.worker_ids, dict.fromkeys(hosts, "rack1"))
