"""Two runs started at the same time on the same hosts (spec edge cases; research R15).

The simulated task `hold_session` keeps the host's session for a while and records in
`SessionCounter` each time another call was already using the same session. Both runs must
complete, and no session may be used by two calls at once.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest
from sim import counter, tasks
from sim.inventory import host_dicts, make_nornir

from .conftest import MakeRunner

pytestmark = pytest.mark.usefixtures("session_counter")

HOSTS = 4


@pytest.mark.parametrize("shared_runner", [True, False], ids=["one-runner", "two-runners-one-pool"])
def test_concurrent_runs_never_use_a_session_at_the_same_time(make_runner: MakeRunner, shared_runner: bool) -> None:
    first_runner = make_runner(workers_per_node=1, hosts_per_worker=8)
    second_runner = first_runner if shared_runner else make_runner(workers_per_node=1, hosts_per_worker=8)
    # Open the sessions first, so both concurrent runs reach the same open sessions.
    assert not make_nornir(HOSTS, runner=first_runner).run(tasks.use_connection).failed

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(make_nornir(HOSTS, runner=runner).run, tasks.hold_session, seconds=0.3)
            for runner in (first_runner, second_runner)
        ]
        results = [future.result(timeout=60) for future in futures]

    for result in results:
        assert sorted(result) == sorted(host_dicts(HOSTS))
        assert not result.failed
    assert counter.overlaps() == {}
    assert counter.opens() == dict.fromkeys(host_dicts(HOSTS), 1)
