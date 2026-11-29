"""Session reuse and a fixed number of workers on large inventories (SC-003, SC-004).

Marked `scale`, so a CI job can select or skip these tests; they run in the default run.
"""

from __future__ import annotations

import pytest
from sim import counter, tasks
from sim.inventory import host_dicts, make_nornir

from .conftest import MakeRunner

pytestmark = [pytest.mark.scale, pytest.mark.usefixtures("session_counter")]


def test_a_second_run_on_1000_hosts_opens_no_session(make_runner: MakeRunner) -> None:
    nr = make_nornir(1000, runner=make_runner())

    first = nr.run(tasks.use_connection)
    assert not first.failed
    assert len(first) == 1000
    assert counter.opens() == dict.fromkeys(host_dicts(1000), 1)

    second = nr.run(tasks.use_connection)
    assert not second.failed
    assert counter.opens() == dict.fromkeys(host_dicts(1000), 1)


def test_2000_hosts_complete_on_workers_per_node_workers(make_runner: MakeRunner) -> None:
    runner = make_runner(workers_per_node=4)

    result = make_nornir(2000, runner=runner).run(tasks.report_worker)

    assert len(result) == 2000
    assert not result.failed
    assert len({hosts[0].result for hosts in result.values()}) == 4
    assert len(runner.worker_ids) == 4
