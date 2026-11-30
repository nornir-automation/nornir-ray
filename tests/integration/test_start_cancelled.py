"""An async run cancelled while its workers start releases what the start took (review finding).

`aexecute` starts the workers in a thread. When the caller cancels the run during that start,
the thread still places the hosts on the workers; the run must then end that placement, or the
pool can never retire those workers.
"""

from __future__ import annotations

import asyncio
import contextlib
import time

from sim import tasks
from sim.inventory import make_nornir

from .conftest import MakeRunner

# Pool settings no other test uses, so the first run starts new workers and takes a while.
POOL = {"workers_per_node": 3, "hosts_per_worker": 5}


def test_async_run_cancelled_during_worker_start_releases_its_placement(make_runner: MakeRunner) -> None:
    runner = make_runner(**POOL)
    nr = make_nornir(2, runner=runner)

    async def cancel_during_start() -> None:
        run = asyncio.ensure_future(nr.arun(tasks.areturn_value))
        await asyncio.sleep(0.2)
        assert not run.done()
        run.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await run

    asyncio.run(cancel_during_start())

    pool = runner._pool  # the leases are not part of the public interface
    assert pool is not None
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and not (pool.worker_ids and not pool._leases):
        time.sleep(0.1)
    assert pool.worker_ids
    assert not pool._leases
