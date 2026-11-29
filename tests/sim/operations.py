"""Simulated Operation, used to compare `RayRunner` with the Nornir runners on Operations.

`SimShow` (Operation name `sim_show`) has two platform tasks, both for the connection `sim`:

- `show` for the platform `simos`, a sync task;
- `ashow` for the platform `asimos`, an async task.

Both are advertised through entry points (`tests/sim/entry_points.py`), so Ray workers find
them in their own `OperationRegistry`. Each returns a `ShowOutput`, which passes the output
check of the Operation. With `ShowInput(bad_output=True)` they return a string instead, so the
output check replaces the result with a failed one holding `OperationOutputError`.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from nornir.core.operations import Operation
from nornir.core.task import Task

OPERATION = "sim_show"
CONNECTION = "sim"
SYNC_PLATFORM = "simos"
ASYNC_PLATFORM = "asimos"


@dataclass
class ShowInput:
    """Input of `sim_show`: the command to show, and whether to return a wrong output type."""

    command: str = "show version"
    bad_output: bool = False


@dataclass
class ShowOutput:
    """Output of `sim_show`: what the host answered, and the platform task that ran."""

    text: str
    platform: str


class SimShow(Operation[ShowInput, ShowOutput]):
    """Show the output of a command on a simulated host."""

    name = OPERATION


def _answer(task: Task, params: ShowInput, platform: str) -> Any:
    text = f"{task.host.name}: {params.command}"
    if params.bad_output:
        return text
    return ShowOutput(text=text, platform=platform)


def show(task: Task, params: ShowInput) -> Any:
    """Sync implementation of `sim_show` for the platform `simos`."""
    return _answer(task, params, SYNC_PLATFORM)


async def ashow(task: Task, params: ShowInput) -> Any:
    """Async implementation of `sim_show` for the platform `asimos`."""
    await asyncio.sleep(0)
    return _answer(task, params, ASYNC_PLATFORM)


#: Entry points of `nornir.plugins.operations`: `{operation name: "module:attribute"}`.
OPERATION_ENTRY_POINTS: dict[str, str] = {OPERATION: "sim.operations:SimShow"}

#: Entry points of `nornir.plugins.operation_tasks`: `{"<operation>.<platform>.<connection>": ...}`.
OPERATION_TASK_ENTRY_POINTS: dict[str, str] = {
    f"{OPERATION}.{SYNC_PLATFORM}.{CONNECTION}": "sim.operations:show",
    f"{OPERATION}.{ASYNC_PLATFORM}.{CONNECTION}": "sim.operations:ashow",
}
