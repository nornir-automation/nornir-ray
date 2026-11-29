"""Sync tasks give the same outcome on `RayRunner` as on `ThreadedRunner` (spec story 1, scenario 1).

Each case runs one simulated sync task over the same hosts with `ThreadedRunner` and with one
`RayRunner` shared by the module, then compares host by host the results, the partial results
and the processor events, top-level and subtask hooks included (research R16).
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest
from nornir.core.exceptions import NornirSubTaskError
from nornir.core.task import Task
from nornir.plugins.runners import ThreadedRunner
from sim import tasks
from sim.compare import RecordingProcessor, assert_same_aggregated, assert_same_processor_events
from sim.inventory import make_nornir

from nornir_ray import RayRunner

HOSTS = 4
FAIL_HOSTS = frozenset({"host0001", "host0003"})

CASES: list[tuple[str, Callable[..., Any], dict[str, Any]]] = [
    ("value", tasks.return_value, {}),
    ("value-with-attributes", tasks.changed_value, {}),
    ("failure-on-some-hosts", tasks.fail, {"fail_hosts": FAIL_HOSTS}),
    ("partial-results", tasks.report_progress, {"steps": 3}),
    ("partial-results-then-failure", tasks.report_progress, {"steps": 2, "fail_hosts": FAIL_HOSTS}),
    ("subtasks", tasks.with_subtasks, {"count": 2}),
    ("subtasks-then-failure", tasks.with_subtasks, {"count": 1, "fail_hosts": FAIL_HOSTS}),
    ("failing-subtask", tasks.failing_subtask, {}),
    ("nested-subtasks", tasks.nested_subtasks, {}),
    ("checkpoints", tasks.checkpoint_loop, {"iterations": 3}),
]


@pytest.fixture(scope="module")
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    """One `RayRunner` with the default settings, shared by the cases of this module."""
    runner = RayRunner()
    yield runner
    runner.close()


@pytest.mark.parametrize(("task", "params"), [(task, params) for _, task, params in CASES], ids=[c[0] for c in CASES])
def test_sync_task_matches_threaded_runner(
    ray_runner: RayRunner, task: Callable[..., Any], params: dict[str, Any]
) -> None:
    threaded_events = RecordingProcessor()
    ray_events = RecordingProcessor()
    expected = make_nornir(HOSTS, runner=ThreadedRunner(), processors=[threaded_events]).run(task, **params)
    actual = make_nornir(HOSTS, runner=ray_runner, processors=[ray_events]).run(task, **params)

    assert_same_aggregated(expected, actual)
    assert_same_processor_events(threaded_events, ray_events)


def test_the_task_name_given_to_run_is_kept(ray_runner: RayRunner) -> None:
    threaded_events = RecordingProcessor()
    ray_events = RecordingProcessor()
    expected = make_nornir(2, runner=ThreadedRunner(), processors=[threaded_events]).run(
        tasks.with_subtasks, name="renamed", severity_level=10
    )
    actual = make_nornir(2, runner=ray_runner, processors=[ray_events]).run(
        tasks.with_subtasks, name="renamed", severity_level=10
    )
    assert_same_aggregated(expected, actual)
    assert_same_processor_events(threaded_events, ray_events)


def test_subtask_error_names_the_driver_stand_in_subtask(ray_runner: RayRunner) -> None:
    result = make_nornir(1, runner=ray_runner).run(tasks.failing_subtask)
    error = result["host0000"][0].exception
    assert isinstance(error, NornirSubTaskError)
    assert isinstance(error.task, Task)
    assert error.task.name == "sub-fail"
    assert error.task.parent_task is not None
    assert error.task.parent_task.name == "failing_subtask"
    assert error.result.failed


def test_zero_hosts_returns_an_empty_result_and_starts_no_worker(ray_session: None) -> None:
    runner = RayRunner()
    try:
        result = make_nornir(0, runner=runner).run(tasks.return_value)
        assert dict(result) == {}
        assert result.name == "return_value"
        assert runner.worker_ids == ()
    finally:
        runner.close()


def test_many_hosts_on_one_small_worker_all_complete(ray_session: None) -> None:
    runner = RayRunner(workers_per_node=1, hosts_per_worker=2)
    try:
        result = make_nornir(200, runner=runner).run(tasks.return_value)
        assert len(runner.worker_ids) == 1
    finally:
        runner.close()
    assert len(result) == 200
    assert not result.failed
    assert all(multi[0].result == f"{host}-ok" for host, multi in result.items())
