"""Write a test-only `dist-info` directory that advertises the simulated plugins (research R16).

Ray workers are other processes, so the simulated plugins must be found there the same way as in
the driver: through entry points. The test session writes this directory into a temporary
directory, puts that directory on `sys.path` in the driver and on `PYTHONPATH` in the Ray
`runtime_env`, and `importlib.metadata` then finds the entry points on both sides.

The groups `nornir.plugins.operations` and `nornir.plugins.operation_tasks` advertise the
simulated Operation of `sim.operations`.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from sim.operations import OPERATION_ENTRY_POINTS, OPERATION_TASK_ENTRY_POINTS

DIST_NAME = "nornir_ray_sim"
DIST_VERSION = "0.0.0"

CONNECTIONS_GROUP = "nornir.plugins.connections"
CAPABILITY_CONNECTIONS_GROUP = "nornir.plugins.capability_connections"
OPERATIONS_GROUP = "nornir.plugins.operations"
OPERATION_TASKS_GROUP = "nornir.plugins.operation_tasks"

CONNECTIONS: dict[str, str] = {"sim": "sim.connection:SimConnection"}
CAPABILITY_CONNECTIONS: dict[str, str] = {"sim_async": "sim.connection:AsyncSimConnection"}
OPERATIONS: dict[str, str] = dict(OPERATION_ENTRY_POINTS)
OPERATION_TASKS: dict[str, str] = dict(OPERATION_TASK_ENTRY_POINTS)


def entry_point_groups() -> dict[str, dict[str, str]]:
    """Return the entry points to advertise, by group: `{group: {name: "module:attribute"}}`."""
    return {
        CONNECTIONS_GROUP: dict(CONNECTIONS),
        CAPABILITY_CONNECTIONS_GROUP: dict(CAPABILITY_CONNECTIONS),
        OPERATIONS_GROUP: dict(OPERATIONS),
        OPERATION_TASKS_GROUP: dict(OPERATION_TASKS),
    }


def render_entry_points(groups: Mapping[str, Mapping[str, str]]) -> str:
    """Return the text of an `entry_points.txt` file for `groups`."""
    sections = []
    for group, entries in groups.items():
        lines = [f"[{group}]", *(f"{name} = {target}" for name, target in entries.items())]
        sections.append("\n".join(lines))
    return "\n\n".join(sections) + "\n"


def write_entry_points(directory: Path, groups: Mapping[str, Mapping[str, str]] | None = None) -> Path:
    """Write the `dist-info` directory into `directory` and return `directory`.

    `directory` is the path to add to `sys.path` and `PYTHONPATH`. `groups` defaults to
    `entry_point_groups()`.
    """
    dist_info = directory / f"{DIST_NAME}-{DIST_VERSION}.dist-info"
    dist_info.mkdir(parents=True, exist_ok=True)
    (dist_info / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: {DIST_NAME}\nVersion: {DIST_VERSION}\n",
        encoding="utf-8",
    )
    (dist_info / "entry_points.txt").write_text(
        render_entry_points(entry_point_groups() if groups is None else groups),
        encoding="utf-8",
    )
    return directory
