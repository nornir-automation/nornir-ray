"""Fixtures for the integration tests that run `RayRunner` on the session Ray."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest

from nornir_ray import RayRunner

MakeRunner = Callable[..., RayRunner]


@pytest.fixture
def make_runner(ray_session: None) -> Iterator[MakeRunner]:
    """Return a factory of `RayRunner`s on the session Ray; every runner it built is closed after the test."""
    runners: list[RayRunner] = []

    def make(**options: Any) -> RayRunner:
        runner = RayRunner(**options)
        runners.append(runner)
        return runner

    yield make
    for runner in runners:
        runner.close()
