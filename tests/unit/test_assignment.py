"""`assign`: rendezvous hashing of hosts over worker identities (data-model.md `HostAssignment`, R4)."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys

import pytest

from nornir_ray.assignment import assign

HOSTS = [f"host{index:04d}" for index in range(500)]
WORKERS = [f"node{node}/{slot}" for node in range(3) for slot in range(4)]


def _score(host: str, worker_id: str) -> int:
    return int.from_bytes(hashlib.blake2b(f"{host}\0{worker_id}".encode()).digest()[:8], "big")


def test_every_host_is_assigned_to_a_given_worker() -> None:
    mapping = assign(HOSTS, WORKERS)
    assert set(mapping) == set(HOSTS)
    assert set(mapping.values()) <= set(WORKERS)


def test_each_host_goes_to_the_highest_blake2b_score() -> None:
    mapping = assign(HOSTS, WORKERS)
    for host in HOSTS:
        assert mapping[host] == max(WORKERS, key=lambda worker: _score(host, worker))


def test_same_result_across_calls_and_input_order() -> None:
    assert assign(HOSTS, WORKERS) == assign(list(reversed(HOSTS)), list(reversed(WORKERS)))


def test_same_result_in_another_process() -> None:
    script = (
        "import json, sys\n"
        "from nornir_ray.assignment import assign\n"
        "hosts, workers = json.load(sys.stdin)\n"
        "print(json.dumps(assign(hosts, workers)))\n"
    )
    # A different hash seed shows that the result does not depend on Python's `hash()`.
    env = {**os.environ, "PYTHONHASHSEED": "12345"}
    completed = subprocess.run(
        [sys.executable, "-c", script],
        input=json.dumps([HOSTS, WORKERS]),
        capture_output=True,
        text=True,
        env=env,
        check=True,
        timeout=60,
    )
    assert json.loads(completed.stdout) == assign(HOSTS, WORKERS)


def test_removing_a_worker_moves_only_its_hosts() -> None:
    before = assign(HOSTS, WORKERS)
    removed = WORKERS[5]
    after = assign(HOSTS, [worker for worker in WORKERS if worker != removed])
    for host in HOSTS:
        if before[host] == removed:
            assert after[host] != removed
        else:
            assert after[host] == before[host]
    assert any(worker == removed for worker in before.values())


def test_adding_a_worker_moves_only_hosts_that_go_to_it() -> None:
    before = assign(HOSTS, WORKERS)
    added = "node9/0"
    after = assign(HOSTS, [*WORKERS, added])
    moved = [host for host in HOSTS if after[host] != before[host]]
    assert moved
    assert all(after[host] == added for host in moved)


def test_hosts_spread_over_workers() -> None:
    assert set(assign(HOSTS, WORKERS).values()) == set(WORKERS)


def test_no_hosts_gives_an_empty_mapping() -> None:
    assert assign([], WORKERS) == {}
    assert assign([], []) == {}


def test_hosts_without_workers_is_an_error() -> None:
    with pytest.raises(ValueError, match="no worker"):
        assign(HOSTS, [])
