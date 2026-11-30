"""Subtask events reach the stand-in of the subtask that sent them (FR-002; review findings).

The worker names each subtask it starts, so the driver matches partial results, completions and
`NornirSubTaskError`s to the right stand-in subtask, also when an async task runs subtasks at
the same time or runs one subtask name more than once.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest
from nornir.core.exceptions import NornirSubTaskError
from nornir.core.inventory import Host
from nornir.core.task import AggregatedResult, MultiResult, PartialResult, Task
from nornir.plugins.runners import AsyncioRunner, ThreadedRunner
from sim import tasks
from sim.inventory import make_nornir

from nornir_ray import RayRunner

HOSTS = 2


@pytest.fixture(scope="module")
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    runner = RayRunner(workers_per_node=1)
    yield runner
    runner.close()


class SubtaskLog:
    """Records, for each subtask stand-in, the partial results reported through it and its results."""

    def __init__(self) -> None:
        self.partials: list[tuple[str, str]] = []
        self.completed: list[tuple[str, str | None]] = []

    def task_started(self, task: Task) -> None: ...
    def task_completed(self, task: Task, result: AggregatedResult) -> None: ...
    def task_instance_started(self, task: Task, host: Host) -> None: ...
    def task_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None: ...
    def subtask_instance_started(self, task: Task, host: Host) -> None: ...

    def subtask_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        self.completed.append((task.name, result[0].result))

    def task_instance_progress(self, task: Task, host: Host, partial: PartialResult) -> None:
        if task.parent_task is not None:
            self.partials.append((task.name, partial.result))


def test_concurrent_async_subtasks_report_through_their_own_stand_ins(ray_runner: RayRunner) -> None:
    log = SubtaskLog()

    result = asyncio.run(make_nornir(HOSTS, runner=ray_runner, processors=[log]).arun(tasks.aconcurrent_subtasks))

    assert not result.failed, {name: hosts[0].exception for name, hosts in result.items()}
    assert len(log.partials) == HOSTS * 4
    for name, partial in log.partials:
        assert partial.split()[0] == name, (name, partial)
    assert sorted(log.completed) == sorted([("left", "left"), ("right", "right")] * HOSTS)


def _failed_stand_in(result: AggregatedResult) -> list[bool]:
    flags = []
    for host_results in result.values():
        error = host_results[0].exception
        assert isinstance(error, NornirSubTaskError), error
        assert isinstance(error.task, Task), error.task
        flags.append(error.task.results.failed)
    return flags


def test_sync_subtask_error_names_the_run_of_the_subtask_that_failed(ray_runner: RayRunner) -> None:
    expected = make_nornir(HOSTS, runner=ThreadedRunner()).run(tasks.first_of_repeated_subtasks_fails)
    actual = make_nornir(HOSTS, runner=ray_runner).run(tasks.first_of_repeated_subtasks_fails)

    assert _failed_stand_in(expected) == [True] * HOSTS
    assert _failed_stand_in(actual) == [True] * HOSTS


def test_async_subtask_error_names_the_run_of_the_subtask_that_failed(ray_runner: RayRunner) -> None:
    async def scenario() -> tuple[AggregatedResult, AggregatedResult]:
        expected = await make_nornir(HOSTS, runner=AsyncioRunner()).arun(tasks.afirst_of_repeated_subtasks_fails)
        actual = await make_nornir(HOSTS, runner=ray_runner).arun(tasks.afirst_of_repeated_subtasks_fails)
        return expected, actual

    expected, actual = asyncio.run(scenario())

    assert _failed_stand_in(expected) == [True] * HOSTS
    assert _failed_stand_in(actual) == [True] * HOSTS
