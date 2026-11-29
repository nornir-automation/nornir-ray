"""The only module that touches private Nornir code (constitution II).

Every private name used here is listed in `dev/knowledge/nornir-private-api.md` with what it
is for. `tests/unit/test_private_api_boundary.py` checks both rules.
"""

from __future__ import annotations

import copy
import hashlib

from nornir.core.inventory import Host
from ray import cloudpickle


def detach_host(host: Host) -> Host:
    """Return a copy of `host` without its sessions, to send to a worker (research R5).

    The copy shares the inventory data (attributes, groups, defaults, data, connection
    options) with `host`; only the session state is new and empty. `host` keeps its sessions.
    Nornir 3.7 has no public way to copy a host without its sessions, so the private session
    caches are replaced here.
    """
    detached = copy.copy(host)
    detached.connections = {}
    detached._async_connections = {}
    detached._capability_connections = {}
    detached._opening = {}
    return detached


def host_fingerprint(host: Host) -> str:
    """Return the `blake2b` hex digest of the cloudpickled detached `host`.

    Two hosts with the same inventory data have the same fingerprint, whatever sessions they
    hold. A worker compares it with the fingerprint of the host it keeps, to know when to close
    the old sessions (data-model.md `HostSlot.fingerprint`).
    """
    return hashlib.blake2b(cloudpickle.dumps(detach_host(host))).hexdigest()
