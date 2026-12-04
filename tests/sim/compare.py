"""Compare the outcome of two runs host by host, and record processor events (research R16).

Parity tests run the same simulated task through a Nornir runner (`ThreadedRunner`,
`AsyncioRunner`) and through `RayRunner`, then compare:

- the `AggregatedResult`s, host by host;
- the partial results and final results of a stream, host by host, in order;
- the processor events recorded by `RecordingProcessor`, host by host, in order.

What the comparison ignores:

- the `ray` attribute on results, which only `RayRunner` sets;
- object identities: hosts, tasks and exceptions are compared by name, type and message;
- the frames of a traceback: a failed result whose `result` is a traceback text is compared by
  the traceback's last line (`ValueError: boom`), because the frames name files and lines of the
  process that ran the task;
- the order between hosts, which depends on scheduling.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Mapping
from typing import Any

from nornir.core.inventory import Host
from nornir.core.task import AggregatedResult, MultiResult, PartialResult, Result, Task

IGNORED_ATTRIBUTES = frozenset({"ray"})
_RESULT_FIELDS = ("name", "changed", "diff", "failed", "severity_level", "stdout", "stderr")
_TRACEBACK_PREFIX = "Traceback (most recent call last):"


def describe_exception(exception: BaseException | None) -> tuple[str, str] | None:
    """Return the qualified type name and the message of `exception`, or `None`."""
    if exception is None:
        return None
    kind = type(exception)
    return (f"{kind.__module__}.{kind.__qualname__}", str(exception))


def _normalize_value(value: Any, failed: bool) -> Any:
    if failed and isinstance(value, str) and value.startswith(_TRACEBACK_PREFIX):
        lines = [line for line in value.splitlines() if line.strip()]
        return lines[-1] if lines else value
    return value


def _host_name(host: Host | None) -> str | None:
    return None if host is None else host.name


def normalize_result(result: Result) -> dict[str, Any]:
    """Return the comparable content of a `Result` as a dict."""
    normalized: dict[str, Any] = {name: getattr(result, name) for name in _RESULT_FIELDS}
    normalized["host"] = _host_name(result.host)
    normalized["result"] = _normalize_value(result.result, result.failed)
    normalized["exception"] = describe_exception(result.exception)
    known = {*_RESULT_FIELDS, "host", "result", "exception", *IGNORED_ATTRIBUTES}
    normalized["extra"] = {key: value for key, value in vars(result).items() if key not in known}
    return normalized


def normalize_multi_result(results: MultiResult) -> dict[str, Any]:
    """Return the comparable content of a `MultiResult`: its name, `failed` and each result."""
    return {
        "name": results.name,
        "failed": results.failed,
        "results": [normalize_result(result) for result in results],
    }


def normalize_partial(partial: PartialResult) -> dict[str, Any]:
    """Return the comparable content of a `PartialResult`."""
    return {
        "name": partial.name,
        "host": _host_name(partial.host),
        "result": partial.result,
        "progress": partial.progress,
    }


def normalize_event(event: PartialResult | Result) -> tuple[str, dict[str, Any]]:
    """Return a stream event as `("partial", ...)` or `("result", ...)`."""
    if isinstance(event, PartialResult):
        return ("partial", normalize_partial(event))
    return ("result", normalize_result(event))


def events_by_host(events: Iterable[PartialResult | Result]) -> dict[str | None, list[tuple[str, dict[str, Any]]]]:
    """Group stream events by host name, keeping their order within each host."""
    grouped: dict[str | None, list[tuple[str, dict[str, Any]]]] = {}
    for event in events:
        grouped.setdefault(_host_name(event.host), []).append(normalize_event(event))
    return grouped


def _diff_mappings(label: str, expected: Mapping[Any, Any], actual: Mapping[Any, Any]) -> list[str]:
    differences = []
    missing = sorted(map(str, expected.keys() - actual.keys()))
    extra = sorted(map(str, actual.keys() - expected.keys()))
    if missing:
        differences.append(f"{label}: hosts missing from the second run: {missing}")
    if extra:
        differences.append(f"{label}: hosts only in the second run: {extra}")
    for key in sorted(expected.keys() & actual.keys(), key=str):
        if expected[key] != actual[key]:
            differences.append(
                f"{label}: host {key!r} differs:\n  expected {expected[key]!r}\n  actual   {actual[key]!r}"
            )
    return differences


def diff_aggregated(expected: AggregatedResult, actual: AggregatedResult) -> list[str]:
    """Return the differences between two `AggregatedResult`s, host by host."""
    differences = []
    if expected.name != actual.name:
        differences.append(f"name: expected {expected.name!r}, actual {actual.name!r}")
    if expected.failed != actual.failed:
        differences.append(f"failed: expected {expected.failed!r}, actual {actual.failed!r}")
    differences += _diff_mappings(
        "results",
        {host: normalize_multi_result(results) for host, results in expected.items()},
        {host: normalize_multi_result(results) for host, results in actual.items()},
    )
    return differences


def diff_events(expected: Iterable[PartialResult | Result], actual: Iterable[PartialResult | Result]) -> list[str]:
    """Return the differences between two sequences of stream events, host by host."""
    return _diff_mappings("events", events_by_host(expected), events_by_host(actual))


def _fail_on(differences: list[str]) -> None:
    if differences:
        raise AssertionError("runs differ:\n" + "\n".join(differences))


def assert_same_aggregated(expected: AggregatedResult, actual: AggregatedResult) -> None:
    """Fail when two `AggregatedResult`s differ for any host."""
    _fail_on(diff_aggregated(expected, actual))


def assert_same_events(expected: Iterable[PartialResult | Result], actual: Iterable[PartialResult | Result]) -> None:
    """Fail when two sequences of stream events differ for any host."""
    _fail_on(diff_events(expected, actual))


def assert_same_processor_events(expected: RecordingProcessor, actual: RecordingProcessor) -> None:
    """Fail when two recording processors logged different events for any host."""
    _fail_on(_diff_mappings("processor events", expected.by_host(), actual.by_host()))


def _task_label(task: Task) -> tuple[str, str | None]:
    parent = task.parent_task
    return (task.name, None if parent is None else parent.name)


class RecordingProcessor:
    """A Nornir processor that logs every hook call, safe to call from several threads.

    Each entry is `(hook, (task name, parent task name), host name, payload)`. The payload is
    the normalized result for the `*_completed` hooks, the normalized partial result for
    `task_instance_progress`, and `None` otherwise. `task_started` and `task_completed` have no
    host: their host name is `None`.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.events: list[tuple[str, tuple[str, str | None], str | None, Any]] = []

    def _record(self, hook: str, task: Task, host: Host | None, payload: Any = None) -> None:
        with self._lock:
            self.events.append((hook, _task_label(task), _host_name(host), payload))

    def task_started(self, task: Task) -> None:
        self._record("task_started", task, None)

    def task_completed(self, task: Task, result: AggregatedResult) -> None:
        payload = {host: normalize_multi_result(results) for host, results in sorted(result.items())}
        self._record("task_completed", task, None, payload)

    def task_instance_started(self, task: Task, host: Host) -> None:
        self._record("task_instance_started", task, host)

    def task_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        self._record("task_instance_completed", task, host, normalize_multi_result(result))

    def subtask_instance_started(self, task: Task, host: Host) -> None:
        self._record("subtask_instance_started", task, host)

    def subtask_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        self._record("subtask_instance_completed", task, host, normalize_multi_result(result))

    def task_instance_progress(self, task: Task, host: Host, partial: PartialResult) -> None:
        self._record("task_instance_progress", task, host, normalize_partial(partial))

    def by_host(self) -> dict[str | None, list[tuple[str, tuple[str, str | None], Any]]]:
        """Return the logged events grouped by host name, in the order they happened."""
        grouped: dict[str | None, list[tuple[str, tuple[str, str | None], Any]]] = {}
        with self._lock:
            for hook, task, host, payload in self.events:
                grouped.setdefault(host, []).append((hook, task, payload))
        return grouped
