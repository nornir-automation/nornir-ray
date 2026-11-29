"""Error types of `nornir_ray` (contracts/public-api.md "Errors", research R14)."""

from __future__ import annotations

import pickle
from typing import Any

import pytest

from nornir_ray import (
    NornirRayError,
    NoWorkerNodeError,
    OperationTaskNotOnWorkerError,
    RayClusterUnreachableError,
    RemoteTaskError,
    RunnerSettingsError,
    TaskNotSerializableError,
    WorkerDiedError,
)
from nornir_ray.errors import NOT_A_NODE_REASON

# (class, constructor keyword arguments, values the message must name)
CASES: list[tuple[type[NornirRayError], dict[str, Any], list[str]]] = [
    (
        TaskNotSerializableError,
        {"task_name": "backup_config", "reason": "cannot pickle '_thread.lock' object"},
        ["backup_config", "cannot pickle '_thread.lock' object"],
    ),
    (
        RayClusterUnreachableError,
        {"address": "10.0.0.1:6379", "reason": "timed out after 10 s"},
        ["10.0.0.1:6379", "timed out after 10 s"],
    ),
    (
        WorkerDiedError,
        {"host": "r1", "node": "node-a", "worker_id": "abc/0", "reason": "actor died"},
        ["r1", "node-a", "abc/0", "actor died"],
    ),
    (
        RemoteTaskError,
        {"type_name": "mylib.WeirdError", "message": "it broke", "host": "r2"},
        ["mylib.WeirdError", "it broke", "r2"],
    ),
    (
        OperationTaskNotOnWorkerError,
        {"operation": "get_facts", "platform": "eos", "connection": "napalm", "host": "r3"},
        ["get_facts", "eos", "napalm", "r3"],
    ),
    (
        NoWorkerNodeError,
        {"role": "server", "address": "10.0.0.1:6379"},
        ["server", "10.0.0.1:6379"],
    ),
    (
        RunnerSettingsError,
        {"field": "workers_per_node", "value": 0, "source": "code"},
        ["workers_per_node", "0", "code"],
    ),
]

IDS = [case[0].__name__ for case in CASES]


@pytest.mark.parametrize(("cls", "kwargs", "named"), CASES, ids=IDS)
def test_error_derives_from_base(cls: type[NornirRayError], kwargs: dict[str, Any], named: list[str]) -> None:
    error = cls(**kwargs)
    assert isinstance(error, NornirRayError)
    assert isinstance(error, Exception)


@pytest.mark.parametrize(("cls", "kwargs", "named"), CASES, ids=IDS)
def test_error_exposes_its_attributes(cls: type[NornirRayError], kwargs: dict[str, Any], named: list[str]) -> None:
    error = cls(**kwargs)
    for name, value in kwargs.items():
        assert getattr(error, name) == value


@pytest.mark.parametrize(("cls", "kwargs", "named"), CASES, ids=IDS)
def test_error_message_names_what_failed(cls: type[NornirRayError], kwargs: dict[str, Any], named: list[str]) -> None:
    message = str(cls(**kwargs))
    for value in named:
        assert value in message


@pytest.mark.parametrize(("cls", "kwargs", "named"), CASES, ids=IDS)
def test_error_survives_pickle(cls: type[NornirRayError], kwargs: dict[str, Any], named: list[str]) -> None:
    error = cls(**kwargs)
    copy = pickle.loads(pickle.dumps(error))
    assert type(copy) is cls
    assert str(copy) == str(error)
    for name, value in kwargs.items():
        assert getattr(copy, name) == value


def test_runner_settings_error_is_a_value_error() -> None:
    error = RunnerSettingsError(field="role", value="boss", source="config")
    assert isinstance(error, ValueError)
    with pytest.raises(ValueError):
        raise error


def test_runner_settings_error_reason_is_kept_through_pickle() -> None:
    error = RunnerSettingsError(field="role", value="boss", source="config", reason="must be both, server or worker")
    copy = pickle.loads(pickle.dumps(error))
    assert copy.reason == "must be both, server or worker"
    assert "must be both, server or worker" in str(copy)


def test_not_a_node_error_names_address_and_says_machine_must_be_a_node() -> None:
    """Spec story 4, scenario 6: tested at unit level because one machine cannot reproduce it."""
    error = RayClusterUnreachableError(address="10.0.0.1:6379", reason=NOT_A_NODE_REASON)
    message = str(error)
    assert "10.0.0.1:6379" in message
    assert "must be a node of the cluster" in message
