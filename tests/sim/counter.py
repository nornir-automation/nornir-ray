"""`SessionCounter`: a named Ray actor that counts session opens and task calls per host.

Simulated connections and simulated tasks run in Ray worker processes. They record what they
do in this actor, so a test in the driver process can read, across processes, how many
sessions each host opened and how many times a task ran for each host (research R16).

The actor also holds the "broken session" marks: a test marks a host's session broken from the
driver, and the simulated connection reports itself as no longer alive in the worker process,
so the task that uses it reopens it.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

import ray

COUNTER_NAME = "nornir-ray-sim-session-counter"
COUNTER_NAMESPACE = "nornir-ray-tests"


@ray.remote(num_cpus=0, max_restarts=0)
class SessionCounter:
    """Record session opens and closes, task calls, and broken-session marks, by host name."""

    def __init__(self) -> None:
        self._opens: Counter[str] = Counter()
        self._closes: Counter[str] = Counter()
        self._calls: Counter[tuple[str, str]] = Counter()
        self._broken: set[str] = set()
        self._overlaps: Counter[str] = Counter()

    def record_open(self, host: str) -> None:
        self._opens[host] += 1

    def record_close(self, host: str) -> None:
        self._closes[host] += 1

    def record_call(self, host: str, task: str) -> None:
        self._calls[(host, task)] += 1

    def record_overlap(self, host: str) -> None:
        self._overlaps[host] += 1

    def opens(self) -> dict[str, int]:
        """Return the number of sessions opened, by host name."""
        return dict(self._opens)

    def overlaps(self) -> dict[str, int]:
        """Return how many times a session was used while another call was using it, by host name."""
        return dict(self._overlaps)

    def closes(self) -> dict[str, int]:
        """Return the number of sessions closed, by host name."""
        return dict(self._closes)

    def calls(self, task: str | None = None) -> dict[str, int]:
        """Return the number of calls by host name, for one task name or for all tasks."""
        result: Counter[str] = Counter()
        for (host, name), count in self._calls.items():
            if task is None or name == task:
                result[host] += count
        return dict(result)

    def mark_broken(self, host: str) -> None:
        self._broken.add(host)

    def is_broken(self, host: str) -> bool:
        return host in self._broken

    def clear_broken(self, host: str) -> None:
        self._broken.discard(host)

    def reset(self) -> None:
        """Forget everything recorded, so that each test starts from zero."""
        self._opens.clear()
        self._closes.clear()
        self._calls.clear()
        self._broken.clear()
        self._overlaps.clear()


_handle: Any = None


def get_counter() -> Any:
    """Return the handle of the `SessionCounter` actor, creating it if it does not exist yet.

    Ray must be initialized in the calling process. The actor lives in a fixed namespace, so the
    driver and every worker process reach the same instance whatever their own namespace. It is
    detached, so it does not die when the process that created it drops its handle; it ends
    with the Ray instance. Each process keeps its handle, so it looks the actor up only once.
    """
    global _handle
    if _handle is None:
        _handle = SessionCounter.options(
            name=COUNTER_NAME,
            namespace=COUNTER_NAMESPACE,
            lifetime="detached",
            get_if_exists=True,
        ).remote()
    return _handle


def opens() -> dict[str, int]:
    """Return the number of sessions opened, by host name."""
    return ray.get(get_counter().opens.remote())


def closes() -> dict[str, int]:
    """Return the number of sessions closed, by host name."""
    return ray.get(get_counter().closes.remote())


def calls(task: str | None = None) -> dict[str, int]:
    """Return the number of task calls by host name, for one task name or for all tasks."""
    return ray.get(get_counter().calls.remote(task))


def overlaps() -> dict[str, int]:
    """Return how many times a session was used by two calls at once, by host name."""
    return ray.get(get_counter().overlaps.remote())


def mark_broken(host: str) -> None:
    """Mark the session of `host` broken: the next task that uses it reopens it."""
    ray.get(get_counter().mark_broken.remote(host))


def reset() -> None:
    """Forget everything the counter recorded."""
    ray.get(get_counter().reset.remote())
