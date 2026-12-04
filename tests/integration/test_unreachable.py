"""An unreachable cluster in roles `server` and `worker` (spec story 4, scenario 3; FR-010; SC-006).

Each scenario runs in its own Python process, so Ray is not initialized there. The script
prints, as JSON on its last line, the error, how long the run took, whether a host ran, whether
Ray is initialized and the child processes of the script (read from `/proc`, so Linux only).
"""

from __future__ import annotations

import json
import socket
import subprocess
import textwrap
import threading
from collections.abc import Callable, Iterator
from typing import Any

import pytest

RunScript = Callable[..., subprocess.CompletedProcess[str]]

SCRIPT = textwrap.dedent(
    """
    import json
    import sys
    import time
    import os
    from pathlib import Path
    import ray
    from nornir.core.task import Result
    from sim.inventory import make_nornir
    from nornir_ray import RayRunner

    address, role, connect_timeout = sys.argv[1], sys.argv[2], float(sys.argv[3])
    ran = []

    def mark_ran(task):
        ran.append(task.host.name)
        return Result(host=task.host)

    runner = RayRunner(address=address, role=role, connect_timeout=connect_timeout)
    started = time.monotonic()
    error = None
    try:
        make_nornir(2, runner=runner).run(mark_ran)
    except Exception as caught:
        error = caught
    elapsed = time.monotonic() - started
    children = []
    for stat in Path("/proc").glob("[0-9]*/stat"):
        try:
            name, rest = stat.read_text().rsplit(")", 1)
        except OSError:
            continue
        if int(rest.split()[1]) == os.getpid():
            children.append(name.split("(", 1)[1])
    print(json.dumps({
        "error": None if error is None else [type(error).__name__, str(error), getattr(error, "address", None)],
        "elapsed": elapsed,
        "ran": ran,
        "initialized": ray.is_initialized(),
        "children": children,
    }), flush=True)
    """
)


def _run(run_script: RunScript, address: str, role: str, connect_timeout: float) -> dict[str, Any]:
    script = f"import sys; sys.argv = ['script', {address!r}, {role!r}, {str(connect_timeout)!r}]\n" + SCRIPT
    completed = run_script(script, timeout=120)
    assert completed.returncode == 0, f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    return json.loads(completed.stdout.strip().splitlines()[-1])


def _assert_unreachable(report: dict[str, Any], address: str) -> None:
    assert report["error"] is not None, "the run did not fail"
    name, message, error_address = report["error"]
    assert name == "RayClusterUnreachableError"
    assert error_address == address
    assert address in message
    assert report["ran"] == []
    assert report["initialized"] is False
    assert report["children"] == [], "a Ray process was started"


@pytest.mark.parametrize("role", ["server", "worker"])
def test_address_where_nothing_listens_fails_within_30_seconds(run_script: RunScript, role: str) -> None:
    address = "127.0.0.1:1"
    report = _run(run_script, address, role, connect_timeout=10.0)
    _assert_unreachable(report, address)
    assert report["elapsed"] < 30


@pytest.fixture
def plain_listener() -> Iterator[str]:
    """A TCP listener that accepts connections and never answers, as a service that is not Ray."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(16)
    accepted: list[socket.socket] = []
    stop = threading.Event()

    def accept() -> None:
        server.settimeout(0.2)
        while not stop.is_set():
            try:
                connection, _ = server.accept()
            except OSError:
                continue
            accepted.append(connection)

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    try:
        yield f"127.0.0.1:{server.getsockname()[1]}"
    finally:
        stop.set()
        thread.join()
        for connection in accepted:
            connection.close()
        server.close()


def test_listener_that_is_not_ray_fails_within_connect_timeout(run_script: RunScript, plain_listener: str) -> None:
    connect_timeout = 3.0
    report = _run(run_script, plain_listener, "worker", connect_timeout=connect_timeout)
    _assert_unreachable(report, plain_listener)
    assert report["elapsed"] < connect_timeout + 5
