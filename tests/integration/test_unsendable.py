"""A task that cannot be sent to the workers fails before any host starts (spec story 5, scenario 5).

FR-020, FR-025, research R11. The driver serializes the task function and its parameters with
`ray.cloudpickle` before any host starts; a failure raises `TaskNotSerializableError` naming the
task and the reason. A task function defined in `__main__` travels by value. An Operation input
built for one host that cannot be serialized fails only that host.
"""

from __future__ import annotations

import asyncio
import subprocess
import textwrap
import threading
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from nornir.core import Nornir
from nornir.core.inventory import Host
from nornir.core.task import AggregatedResult
from sim import counter, tasks
from sim.inventory import make_nornir
from sim.operations import CONNECTION, OPERATION, SYNC_PLATFORM, ShowInput, ShowOutput

from nornir_ray import RayRunner, TaskNotSerializableError

RunScript = Callable[..., subprocess.CompletedProcess[str]]

LOCK_REASON = "cannot pickle '_thread.lock' object"


@pytest.fixture
def ray_runner(ray_session: None) -> Iterator[RayRunner]:
    runner = RayRunner(workers_per_node=1)
    yield runner
    runner.close()


def _run_operation(nr: Nornir, params: Any) -> AggregatedResult:
    with nr.run_operation(OPERATION, params, connection=CONNECTION) as stream:
        return stream.result()


@pytest.mark.usefixtures("session_counter")
def test_lock_in_parameters_fails_the_run_before_any_host_starts(ray_runner: RayRunner) -> None:
    nr = make_nornir(2, runner=ray_runner)
    with pytest.raises(TaskNotSerializableError) as caught:
        nr.run(tasks.count_call, fail_hosts=[threading.Lock()])

    assert caught.value.task_name == "count_call"
    assert LOCK_REASON in caught.value.reason
    assert "count_call" in str(caught.value)
    assert counter.calls() == {}
    assert ray_runner.worker_ids == ()


@pytest.mark.usefixtures("session_counter")
def test_lock_in_async_parameters_fails_the_run_before_any_host_starts(ray_runner: RayRunner) -> None:
    nr = make_nornir(2, runner=ray_runner)
    with pytest.raises(TaskNotSerializableError) as caught:
        asyncio.run(nr.arun(tasks.acount_call, fail_hosts=[threading.Lock()]))

    assert caught.value.task_name == "acount_call"
    assert LOCK_REASON in caught.value.reason
    assert counter.calls() == {}


def test_shared_operation_input_that_cannot_be_sent_fails_the_run(ray_runner: RayRunner) -> None:
    hosts = {f"{SYNC_PLATFORM}-{i}": {"hostname": f"{SYNC_PLATFORM}-{i}", "platform": SYNC_PLATFORM} for i in range(2)}
    nr = make_nornir(hosts=hosts, runner=ray_runner)
    with pytest.raises(TaskNotSerializableError) as caught:
        _run_operation(nr, ShowInput(command=threading.Lock()))  # ty: ignore[invalid-argument-type]

    assert caught.value.task_name == OPERATION
    assert LOCK_REASON in caught.value.reason
    assert ray_runner.worker_ids == ()


def test_per_host_operation_input_that_cannot_be_sent_fails_only_that_host(ray_runner: RayRunner) -> None:
    hosts = {f"{SYNC_PLATFORM}-{i}": {"hostname": f"{SYNC_PLATFORM}-{i}", "platform": SYNC_PLATFORM} for i in range(3)}
    bad_host = f"{SYNC_PLATFORM}-1"

    def per_host(host: Host) -> ShowInput:
        if host.name == bad_host:
            return ShowInput(command=threading.Lock())  # ty: ignore[invalid-argument-type]
        return ShowInput(command=f"show {host.name}")

    result = _run_operation(make_nornir(hosts=hosts, runner=ray_runner), per_host)

    assert result.failed_hosts.keys() == {bad_host}
    error = result[bad_host][0].exception
    assert isinstance(error, TaskNotSerializableError)
    assert error.task_name == OPERATION
    assert LOCK_REASON in error.reason
    for host in set(hosts) - {bad_host}:
        output = result[host][0].result
        assert isinstance(output, ShowOutput)
        assert output.text == f"{host}: show {host}"


def test_task_defined_in_main_runs_by_value(run_script: RunScript) -> None:
    script = textwrap.dedent(
        """
        from nornir.core.task import Result
        from sim.inventory import make_nornir
        from nornir_ray import RayRunner

        def from_main(task, suffix):
            return Result(host=task.host, result=task.host.name + suffix)

        assert from_main.__module__ == "__main__"
        runner = RayRunner(workers_per_node=1)
        try:
            result = make_nornir(2, runner=runner).run(from_main, suffix="-main")
        finally:
            runner.close()
        for host, multi in sorted(result.items()):
            print(f"{host}={multi[0].result} failed={multi.failed}", flush=True)
        """
    )
    completed = run_script(script)

    assert completed.returncode == 0, f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    assert "host0000=host0000-main failed=False" in completed.stdout
    assert "host0001=host0001-main failed=False" in completed.stdout
