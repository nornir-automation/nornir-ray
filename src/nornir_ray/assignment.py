"""Host assignment by rendezvous hashing over worker identities (FR-013, research R4).

Each host goes to the worker with the highest score, where the score of a pair is the first
8 bytes of `blake2b(host + "\\0" + worker_id)`. The result depends only on the host names and
the worker identities, so removing a worker moves only its hosts, and adding a worker moves
only the hosts that go to it.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable


def _score(host: str, worker_id: str) -> int:
    digest = hashlib.blake2b(f"{host}\0{worker_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def assign(host_names: Iterable[str], worker_ids: Iterable[str]) -> dict[str, str]:
    """Return the worker identity of each host.

    Raises `ValueError` when there are hosts but no worker. A tie between two scores goes to
    the greater worker identity, so the result does not depend on the order of the inputs.
    """
    workers = sorted(set(worker_ids))
    hosts = list(host_names)
    if hosts and not workers:
        raise ValueError(f"Cannot assign {len(hosts)} hosts: no worker is available")
    return {host: max(workers, key=lambda worker: (_score(host, worker), worker)) for host in hosts}
