"""A worker that dies fails only the hosts it served, and is replaced at the next run.

Spec story 5, scenario 2; FR-016, FR-017. One `TaskWorker` process is killed with `SIGKILL`
while every host runs a long task. Each host the worker served fails with `WorkerDiedError`
naming the host, the node and the worker; the other hosts succeed; each task ran once per
host. The dead worker's slot stays empty for the rest of the run and is filled at the start of
the next run.
"""

from __future__ import annotations

import asyncio
import os
import signal
import threading
import time
from pathlib import Path

import pytest
from sim import counter, tasks
from sim.inventory import make_nornir

from nornir_ray import RayRunner, WorkerDiedError
from nornir_ray.assignment import assign

HOSTS = 6


def _kill_first_worker(pid_dir: Path, killed: list[int], within: float = 30.0) -> None:
    """Wait for the first PID file in `pid_dir`, then kill that worker process."""
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        files = sorted(pid_dir.glob("host*[0-9]"))
        if files:
            pid = int(files[0].read_text())
            os.kill(pid, signal.SIGKILL)
            killed.append(pid)
            return
        time.sleep(0.05)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.usefixtures("session_counter")
def test_killed_worker_fails_its_hosts_with_worker_died_error(tmp_path: Path, asynchronous: bool) -> None:
    runner = RayRunner(workers_per_node=2, hosts_per_worker=HOSTS)
    try:
        nr = make_nornir(HOSTS, runner=runner)
        assert not nr.run(tasks.return_value).failed
        workers_before = runner.worker_ids
        assert len(workers_before) == 2

        killed: list[int] = []
        killer = threading.Thread(target=_kill_first_worker, args=(tmp_path, killed))
        killer.start()
        if asynchronous:
            result = asyncio.run(nr.arun(tasks.areport_pid_then_block, pid_dir=str(tmp_path), seconds=5.0))
        else:
            result = nr.run(tasks.report_pid_then_block, pid_dir=str(tmp_path), seconds=5.0)
        killer.join()
        assert killed, "no worker wrote its PID"

        pids = {path.name: int(path.read_text()) for path in tmp_path.glob("host*[0-9]")}
        dead_hosts = {host for host, pid in pids.items() if pid == killed[0]}
        dead_worker = assign([next(iter(dead_hosts))], workers_before)[next(iter(dead_hosts))]
        expected_dead = {
            host for host, worker in assign(nr.inventory.hosts, workers_before).items() if worker == dead_worker
        }
        assert dead_hosts <= expected_dead

        assert result.failed_hosts.keys() == expected_dead
        for host in expected_dead:
            error = result[host][0].exception
            assert isinstance(error, WorkerDiedError), repr(error)
            assert error.host == host
            assert error.worker_id == dead_worker
            assert error.node == dead_worker.rsplit("/", 1)[0]
        for host in set(nr.inventory.hosts) - expected_dead:
            assert not result[host].failed

        assert counter.calls("report_pid") == {host: 1 for host in pids}
        assert set(pids) == set(nr.inventory.hosts)

        # The slot stays empty for the rest of the run, and is filled at the next run.
        assert runner.worker_ids == tuple(worker for worker in workers_before if worker != dead_worker)
        after = nr.run(tasks.return_value)
        assert not after.failed
        assert runner.worker_ids == workers_before
    finally:
        runner.close()
