"""`RunLocation`, the `ray` attribute of each host's final result (data-model.md)."""

from __future__ import annotations

import dataclasses
import pickle
import typing

import pytest

from nornir_ray import RunLocation


def _location() -> RunLocation:
    return RunLocation(node_id="n1", node_name="node-a", site="paris", worker_id="n1/0")


def test_fields_and_types() -> None:
    hints = typing.get_type_hints(RunLocation)
    assert [field.name for field in dataclasses.fields(RunLocation)] == ["node_id", "node_name", "site", "worker_id"]
    assert hints["node_id"] is str
    assert hints["node_name"] is str
    assert hints["site"] == str | None
    assert hints["worker_id"] is str


def test_values_are_kept() -> None:
    location = _location()
    assert location.node_id == "n1"
    assert location.node_name == "node-a"
    assert location.site == "paris"
    assert location.worker_id == "n1/0"


def test_site_may_be_empty() -> None:
    assert RunLocation(node_id="n1", node_name="n1", site=None, worker_id="n1/1").site is None


def test_is_frozen() -> None:
    location = _location()
    with pytest.raises(dataclasses.FrozenInstanceError):
        location.site = "london"  # ty: ignore[invalid-assignment]


def test_is_picklable_and_comparable() -> None:
    location = _location()
    assert pickle.loads(pickle.dumps(location)) == location
    assert hash(location) == hash(_location())
