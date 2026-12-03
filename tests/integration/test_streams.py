"""`nr.stream` and `nr.submit` give the same events per host on `RayRunner` as on `ThreadedRunner` (FR-004)."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from nornir.core import Nornir
from nornir.core.run import RunHandle
from nornir.core.task import PartialResult, Result
from nornir.plugins.runners import ThreadedRunner
from sim import tasks
from sim.compare import assert_same_aggregated, assert_same_events
from sim.inventory import make_nornir

from nornir_ray import RayRunner

HOSTS = 3
FAIL_HOSTS = frozenset({"host0002"})

CASES: list[tuple[str, Callable[..., Any], dict[str, Any]]] = [
    ("value", tasks.return_value, {}),
    ("partial-results", tasks.report_progress, {"steps": 3}),
    ("partial-results-then-failure", tasks.report_progress, {"steps": 2, "fail_hosts": FAIL_HOSTS}),
    ("subtasks", tasks.with_subtasks, {"count": 2}),
    ("nested-subtasks", tasks.nested_subtasks, {}),
]
IDS = [case[0] for case in CASES]
PARAMS = [(task, params) for _, task, params in CASES]


@pytest.fixture(scope="module")
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    runner = RayRunner(workers_per_node=2)
    yield runner
    runner.close()


@pytest.mark.parametrize(("task", "params"), PARAMS, ids=IDS)
def test_stream_events_match_threaded_runner(
    ray_runner: RayRunner, task: Callable[..., Any], params: dict[str, Any]
) -> None:
    with make_nornir(HOSTS, runner=ThreadedRunner()).stream(task, **params) as stream:
        expected: list[PartialResult | Result] = list(stream)
        expected_result = stream.result()
    with make_nornir(HOSTS, runner=ray_runner).stream(task, **params) as stream:
        actual: list[PartialResult | Result] = list(stream)
        actual_result = stream.result()

    assert_same_events(expected, actual)
    assert_same_aggregated(expected_result, actual_result)


def _submit_and_collect_events(
    nr: Nornir, task: Callable[..., Any], params: dict[str, Any], gate: Path
) -> tuple[RunHandle, list[PartialResult | Result]]:
    """Submit `task` behind `gate`, subscribe to the events, then open the gate.

    `RunHandle.events()` does not replay the events produced before the call, so every host
    waits at the gate until the test has subscribed.
    """
    wrapper = tasks.gated_generator if inspect.isgeneratorfunction(task) else tasks.gated
    handle = nr.submit(wrapper, name=getattr(task, "__name__", "task"), gate=str(gate), inner=task, **params)
    events = handle.events()
    gate.touch()
    return handle, list(events)


@pytest.mark.parametrize(("task", "params"), PARAMS, ids=IDS)
def test_submit_events_match_threaded_runner(
    ray_runner: RayRunner, task: Callable[..., Any], params: dict[str, Any], tmp_path: Path
) -> None:
    expected_handle, expected = _submit_and_collect_events(
        make_nornir(HOSTS, runner=ThreadedRunner()), task, params, tmp_path / "threaded-gate"
    )
    actual_handle, actual = _submit_and_collect_events(
        make_nornir(HOSTS, runner=ray_runner), task, params, tmp_path / "ray-gate"
    )

    assert_same_events(expected, actual)
    assert_same_aggregated(expected_handle.result(timeout=60), actual_handle.result(timeout=60))
