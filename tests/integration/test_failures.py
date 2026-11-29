"""A task failure affects only its host and keeps its type (spec story 5, scenario 1; FR-015, FR-021).

A `ValueError("boom")` on one host gives that host the same `ValueError` as with
`ThreadedRunner` and `AsyncioRunner`, and the other hosts succeed. An exception that cannot be
pickled reaches the driver as `RemoteTaskError` with the original type name, message and host.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest
from nornir.plugins.runners import AsyncioRunner, ThreadedRunner
from sim import tasks
from sim.compare import assert_same_aggregated
from sim.inventory import make_nornir

from nornir_ray import RayRunner, RemoteTaskError

HOSTS = 4
FAILED_HOST = "host0002"


@pytest.fixture(scope="module")
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    runner = RayRunner(workers_per_node=2)
    yield runner
    runner.close()


def test_sync_failure_affects_only_its_host(ray_runner: RayRunner) -> None:
    expected = make_nornir(HOSTS, runner=ThreadedRunner()).run(tasks.fail, fail_hosts={FAILED_HOST})
    actual = make_nornir(HOSTS, runner=ray_runner).run(tasks.fail, fail_hosts={FAILED_HOST})

    assert_same_aggregated(expected, actual)
    assert actual.failed_hosts.keys() == {FAILED_HOST}
    error = actual[FAILED_HOST][0].exception
    assert type(error) is ValueError
    assert str(error) == tasks.BOOM
    assert all(actual[host][0].result == "ok" for host in actual if host != FAILED_HOST)


def test_async_failure_affects_only_its_host(ray_runner: RayRunner) -> None:
    expected = asyncio.run(make_nornir(HOSTS, runner=AsyncioRunner()).arun(tasks.afail, fail_hosts={FAILED_HOST}))
    actual = asyncio.run(make_nornir(HOSTS, runner=ray_runner).arun(tasks.afail, fail_hosts={FAILED_HOST}))

    assert_same_aggregated(expected, actual)
    assert actual.failed_hosts.keys() == {FAILED_HOST}
    error = actual[FAILED_HOST][0].exception
    assert type(error) is ValueError
    assert str(error) == tasks.BOOM


def test_unpicklable_exception_arrives_as_remote_task_error(ray_runner: RayRunner) -> None:
    result = make_nornir(2, runner=ray_runner).run(tasks.raise_unpicklable)

    for host in ("host0000", "host0001"):
        error = result[host][0].exception
        assert isinstance(error, RemoteTaskError)
        assert error.type_name == "sim.tasks.UnpicklableError"
        assert error.message == f"cannot pickle me on {host}"
        assert error.host == host
