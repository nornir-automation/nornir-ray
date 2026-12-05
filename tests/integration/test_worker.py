"""Driver-to-worker protocol of `TaskWorker`, sync path (contracts/worker-protocol.md, research R3).

Each test creates a `TaskWorker` directly on the session Ray, sends it `TaskCall`s built from
simulated hosts, and reads the stream of wire events that `run` returns.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest
import ray
from nornir.core.configuration import Config
from nornir.core.inventory import Host
from nornir.plugins.runners import ThreadedRunner
from sim import counter, tasks
from sim.compare import normalize_multi_result
from sim.inventory import make_nornir

from nornir_ray import RemoteTaskError
from nornir_ray._nornir_adapter import detach_host, host_fingerprint
from nornir_ray.wire import (
    TaskCall,
    WireEvent,
    WireFinal,
    WirePartial,
    WireResult,
    WireSubtaskCompleted,
    WireSubtaskStarted,
    from_portable,
    rebuild_results,
)
from nornir_ray.worker import TaskWorker, WorkerStatus

pytestmark = pytest.mark.usefixtures("session_counter")

WORKER_ID = "test-node/0"


@pytest.fixture
def worker(ray_session: None) -> Iterator[Any]:
    """A `TaskWorker` with room for 2 hosts at once and 1 abandoned call, killed after the test."""
    handle: Any = TaskWorker.options(num_cpus=0, max_restarts=0, max_task_retries=0).remote(WORKER_ID, 2, 1)
    ray.get(handle.ready.remote(), timeout=60)
    yield handle
    ray.kill(handle)


@pytest.fixture
def hosts() -> dict[str, Host]:
    return dict(make_nornir(3).inventory.hosts)


def make_call(host: Host, fn: Callable[..., Any], *, site: str | None = None, **params: Any) -> TaskCall:
    detached = detach_host(host)
    return TaskCall(
        host=detached,
        fingerprint=host_fingerprint(host),
        site=site,
        fn=fn,
        params=params,
        operation=None,
        asynchronous=False,
        name=getattr(fn, "__name__", "task"),
        severity_level=20,
        global_dry_run=False,
        config=Config(),
    )


def collect(worker: Any, call: TaskCall) -> list[WireEvent]:
    return [ray.get(ref) for ref in worker.run.remote(call)]


def final(events: list[WireEvent]) -> WireFinal:
    finals = [event for event in events if isinstance(event, WireFinal)]
    assert len(finals) == 1, events
    assert events[-1] is finals[0], "WireFinal must be the last event"
    return finals[0]


def top(event: WireFinal) -> WireResult:
    first = event.results[0]
    assert isinstance(first, WireResult)
    return first


def test_ready_reports_the_worker_and_its_node(worker: Any) -> None:
    status = ray.get(worker.ready.remote())
    assert isinstance(status, WorkerStatus)
    assert status.worker_id == WORKER_ID
    node_ids = {node["NodeID"] for node in ray.nodes() if node["Alive"]}
    assert status.node_id in node_ids
    assert status.node_name
    assert status.abandoned_running == 0
    assert status.active_calls == 0


def test_run_streams_exactly_one_final_with_the_result_and_location(worker: Any, hosts: dict[str, Host]) -> None:
    events = collect(worker, make_call(hosts["host0000"], tasks.return_value, site="paris"))
    assert len(events) == 1
    event = final(events)
    result = top(event)
    assert result.result == "host0000-ok"
    assert result.name == "return_value"
    assert result.failed is False
    status = ray.get(worker.status.remote())
    assert event.location.worker_id == WORKER_ID
    assert event.location.node_id == status.node_id
    assert event.location.node_name == status.node_name
    assert event.location.site == "paris"


def test_partial_results_stream_in_order_before_the_final(worker: Any, hosts: dict[str, Host]) -> None:
    events = collect(worker, make_call(hosts["host0000"], tasks.report_progress, steps=3))
    partials = [event for event in events[:-1] if isinstance(event, WirePartial)]
    assert len(partials) == len(events) - 1
    assert [(p.result, p.progress, p.name) for p in partials] == [
        ("step 0", 1 / 3, "report_progress"),
        ("step 1", 2 / 3, "report_progress"),
        ("step 2", 1.0, "report_progress"),
    ]
    assert top(final(events)).result == "done"


def test_subtask_events_stream_in_order_with_their_results(worker: Any, hosts: dict[str, Host]) -> None:
    events = collect(worker, make_call(hosts["host0000"], tasks.with_subtasks, count=2))
    kinds = [(type(event).__name__, getattr(event, "name", None)) for event in events]
    assert kinds == [
        ("WireSubtaskStarted", "sub-0"),
        ("WireSubtaskCompleted", "sub-0"),
        ("WireSubtaskStarted", "sub-1"),
        ("WireSubtaskCompleted", "sub-1"),
        ("WireSubtaskStarted", "sub-progress"),
        ("WirePartial", "sub-progress"),
        ("WirePartial", "sub-progress"),
        ("WireSubtaskCompleted", "sub-progress"),
        ("WireFinal", None),
    ]
    started = events[0]
    assert isinstance(started, WireSubtaskStarted)
    assert started.params == {"value": 0}
    completed = events[1]
    assert isinstance(completed, WireSubtaskCompleted)
    assert [entry.result for entry in completed.results if isinstance(entry, WireResult)] == [0]
    event = final(events)
    assert [entry.name for entry in event.results if isinstance(entry, WireResult)] == [
        "with_subtasks",
        "sub-0",
        "sub-1",
        "sub-progress",
    ]
    assert top(event).result == [0, 1]


def test_final_results_match_threaded_runner_with_nested_subtasks(worker: Any, hosts: dict[str, Host]) -> None:
    host = hosts["host0000"]
    event = final(collect(worker, make_call(host, tasks.nested_subtasks)))
    remote = rebuild_results(event.results, host, "nested_subtasks")
    local = make_nornir(1, runner=ThreadedRunner()).run(tasks.nested_subtasks)["host0000"]
    assert normalize_multi_result(remote) == normalize_multi_result(local)


def test_extra_result_attributes_reach_the_driver(worker: Any, hosts: dict[str, Host]) -> None:
    event = final(collect(worker, make_call(hosts["host0000"], tasks.changed_value)))
    result = top(event)
    assert result.changed is True
    assert result.diff == "+host0000"
    assert result.extra == {"extra": "x"}


def test_failing_task_ends_with_a_failed_final_and_run_does_not_raise(worker: Any, hosts: dict[str, Host]) -> None:
    event = final(collect(worker, make_call(hosts["host0000"], tasks.fail)))
    result = top(event)
    assert result.failed is True
    error = from_portable(result.exception)
    assert type(error) is ValueError
    assert str(error) == tasks.BOOM


def test_exception_that_cannot_be_pickled_becomes_remote_task_error(worker: Any, hosts: dict[str, Host]) -> None:
    event = final(collect(worker, make_call(hosts["host0000"], tasks.raise_unpicklable)))
    error = from_portable(top(event).exception)
    assert isinstance(error, RemoteTaskError)
    assert error.type_name == "sim.tasks.UnpicklableError"
    assert error.host == "host0000"


def test_task_runs_once_per_call(worker: Any, hosts: dict[str, Host]) -> None:
    final(collect(worker, make_call(hosts["host0000"], tasks.count_call, fail_hosts={"host0000"})))
    assert counter.calls("count_call") == {"host0000": 1}


def test_sessions_are_kept_between_calls_and_closed_by_close(worker: Any, hosts: dict[str, Host]) -> None:
    for _ in range(2):
        for name in ("host0000", "host0001"):
            assert not top(final(collect(worker, make_call(hosts[name], tasks.use_connection)))).failed
    assert counter.opens() == {"host0000": 1, "host0001": 1}
    assert counter.closes() == {}

    ray.get(worker.close.remote())
    assert counter.closes() == {"host0000": 1, "host0001": 1}

    final(collect(worker, make_call(hosts["host0000"], tasks.use_connection)))
    assert counter.opens() == {"host0000": 2, "host0001": 1}


def _run_concurrently(worker: Any, calls: list[TaskCall]) -> float:
    started = time.monotonic()
    streams = [worker.run.remote(call) for call in calls]
    for stream in streams:
        for ref in stream:
            ray.get(ref)
    return time.monotonic() - started


def test_one_call_per_host_at_a_time(worker: Any, hosts: dict[str, Host]) -> None:
    host = hosts["host0000"]
    elapsed = _run_concurrently(worker, [make_call(host, tasks.block, seconds=0.5) for _ in range(2)])
    assert elapsed >= 1.0


def test_different_hosts_run_at_the_same_time(worker: Any, hosts: dict[str, Host]) -> None:
    calls = [make_call(hosts[name], tasks.block, seconds=0.8) for name in ("host0000", "host0001")]
    elapsed = _run_concurrently(worker, calls)
    assert elapsed < 1.5


def test_admission_limits_hosts_at_once_to_hosts_per_worker(worker: Any, hosts: dict[str, Host]) -> None:
    calls = [make_call(host, tasks.block, seconds=0.5) for host in hosts.values()]
    elapsed = _run_concurrently(worker, calls)
    assert elapsed >= 1.0


def test_status_counts_active_calls(worker: Any, hosts: dict[str, Host]) -> None:
    stream = worker.run.remote(make_call(hosts["host0000"], tasks.block, seconds=1.0))
    deadline = time.monotonic() + 5
    while ray.get(worker.status.remote()).active_calls != 1:
        assert time.monotonic() < deadline, "the call never became active"
        time.sleep(0.05)
    for ref in stream:
        ray.get(ref)
    assert ray.get(worker.status.remote()).active_calls == 0


def test_call_that_waits_for_an_abandoned_call_opens_new_sessions(worker: Any, hosts: dict[str, Host]) -> None:
    """The host's next call can reach the worker before `abandon`: it still opens new sessions."""
    host = hosts["host0000"]
    final(collect(worker, make_call(host, tasks.session_then_block)))
    assert counter.opens() == {"host0000": 1}

    blocked = make_call(host, tasks.session_then_block, block_hosts=["host0000"], seconds=3.0)
    blocked_stream = worker.run.remote(blocked)
    time.sleep(0.5)  # the blocked call's thread now runs the task
    waiting_stream = worker.run.remote(make_call(host, tasks.session_then_block))
    time.sleep(0.5)  # the next call now waits for the host's slot
    ray.get(worker.abandon.remote(blocked.call_id))

    assert [ray.get(ref) for ref in blocked_stream] == []
    result = top(final([ray.get(ref) for ref in waiting_stream]))
    assert result.result == "on time"
    assert counter.opens() == {"host0000": 2}
