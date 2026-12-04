"""The `ray` attribute set on each host's final result (FR-023, research R13)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class RunLocation:
    """Where a host's task ran: the Ray node, the host's site and the worker."""

    node_id: str
    node_name: str
    site: str | None
    worker_id: str


#: Name of the attribute that holds a `RunLocation` on each host's top-level result.
RAY_ATTRIBUTE = "ray"
