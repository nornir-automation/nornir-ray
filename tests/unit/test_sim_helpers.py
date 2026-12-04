"""Checks of the simulation helpers that need no Ray: entry points, inventory, comparison."""

from __future__ import annotations

import pickle
from importlib.metadata import entry_points

import pytest
from nornir.plugins.runners import ThreadedRunner
from sim import tasks
from sim.compare import (
    RecordingProcessor,
    assert_same_aggregated,
    assert_same_processor_events,
    diff_aggregated,
    normalize_result,
)
from sim.entry_points import CAPABILITY_CONNECTIONS_GROUP, CONNECTIONS_GROUP, render_entry_points
from sim.inventory import make_nornir


def test_entry_points_advertise_the_simulated_connections() -> None:
    sync = {entry.name: entry.value for entry in entry_points(group=CONNECTIONS_GROUP)}
    capability = {entry.name: entry.value for entry in entry_points(group=CAPABILITY_CONNECTIONS_GROUP)}
    assert sync["sim"] == "sim.connection:SimConnection"
    assert capability["sim_async"] == "sim.connection:AsyncSimConnection"


def test_render_entry_points_writes_empty_groups() -> None:
    text = render_entry_points({"a": {"x": "m:X"}, "b": {}})
    assert text == "[a]\nx = m:X\n\n[b]\n"


def test_make_nornir_builds_hosts_groups_and_defaults() -> None:
    nr = make_nornir(
        hosts={"h1": {"hostname": "10.0.0.1", "groups": ["child"], "data": {"own": 1}}},
        groups={"parent": {"data": {"from_parent": 2}}, "child": {"groups": ["parent"], "platform": "eos"}},
        defaults={"username": "admin", "data": {"from_defaults": 3}},
    )
    host = nr.inventory.hosts["h1"]
    assert host.hostname == "10.0.0.1"
    assert host.platform == "eos"
    assert host.username == "admin"
    assert (host["own"], host["from_parent"], host["from_defaults"]) == (1, 2, 3)


def test_identical_runs_compare_equal() -> None:
    first, second = RecordingProcessor(), RecordingProcessor()
    # Each run gets its own Nornir object: a failed host is skipped by later runs of the same one.
    one = make_nornir(4, runner=ThreadedRunner(), processors=[first]).run(tasks.with_subtasks, fail_hosts={"host0001"})
    two = make_nornir(4, runner=ThreadedRunner(), processors=[second]).run(tasks.with_subtasks, fail_hosts={"host0001"})
    assert one.failed_hosts.keys() == {"host0001"}
    assert_same_aggregated(one, two)
    assert_same_processor_events(first, second)
    hooks = [hook for hook, _, _ in first.by_host()["host0000"]]
    assert "subtask_instance_completed" in hooks
    assert "task_instance_progress" in hooks


def test_different_runs_are_reported() -> None:
    one = make_nornir(2, runner=ThreadedRunner()).run(tasks.return_value)
    two = make_nornir(2, runner=ThreadedRunner()).run(tasks.return_value, fail_hosts={"host0000"})
    differences = diff_aggregated(one, two)
    assert any("host0000" in line for line in differences)
    with pytest.raises(AssertionError, match="host0000"):
        assert_same_aggregated(one, two)


def test_failed_traceback_is_compared_by_its_last_line() -> None:
    nr = make_nornir(1)
    result = nr.with_runner(ThreadedRunner()).run(tasks.fail)
    normalized = normalize_result(result["host0000"][0])
    assert normalized["result"] == "ValueError: boom"
    assert normalized["exception"] == ("builtins.ValueError", "boom")


def test_unpicklable_error_cannot_be_pickled() -> None:
    with pytest.raises(TypeError):
        pickle.dumps(tasks.UnpicklableError("x"))
