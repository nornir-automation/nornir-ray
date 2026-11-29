"""Roles `server` and `worker` on a multi-node cluster (spec story 4, scenarios 1 and 2; FR-008).

Each scenario runs in its own Python process with its own `ray.cluster_utils.Cluster`: a head
node and two worker nodes, all on this machine. The runner connects the process to the cluster
itself. Each host reports the node it ran on; the script prints the result as JSON on its last
line.
"""

from __future__ import annotations

import json
import subprocess
import textwrap
from collections.abc import Callable
from typing import Any

RunScript = Callable[..., subprocess.CompletedProcess[str]]

PRELUDE = textwrap.dedent(
    """
    import json
    import ray
    from ray.cluster_utils import Cluster
    from nornir.core.task import Result
    from sim.inventory import make_nornir
    from nornir_ray import RayRunner
    from nornir_ray.errors import NoWorkerNodeError

    def report_node(task):
        return Result(host=task.host, result=ray.get_runtime_context().get_node_id())

    def make_cluster(worker_nodes=2, worker_cpus=1):
        cluster = Cluster(initialize_head=True, connect=False, head_node_args={"num_cpus": 1})
        for _ in range(worker_nodes):
            cluster.add_node(num_cpus=worker_cpus)
        cluster.wait_for_nodes()
        return cluster

    def report(cluster, runner, result=None, error=None):
        print(json.dumps({
            "driver_node": ray.get_runtime_context().get_node_id() if ray.is_initialized() else None,
            "gcs_address": ray.get_runtime_context().gcs_address if ray.is_initialized() else None,
            "cluster_address": cluster.address,
            "nodes": sorted(node["NodeID"] for node in ray.nodes() if node["Alive"]) if ray.is_initialized() else [],
            "worker_nodes": sorted({worker.rsplit("/", 1)[0] for worker in runner.worker_ids}),
            "host_nodes": {} if result is None else {host: multi[0].result for host, multi in result.items()},
            "failed": None if result is None else result.failed,
            "error": None if error is None else [type(error).__name__, str(error)],
        }), flush=True)
    """
)


def _run(run_script: RunScript, body: str) -> dict[str, Any]:
    completed = run_script(PRELUDE + textwrap.dedent(body), timeout=240)
    assert completed.returncode == 0, f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    return json.loads(completed.stdout.strip().splitlines()[-1])


def test_role_server_runs_no_host_and_no_worker_on_the_driver_node(run_script: RunScript) -> None:
    report = _run(
        run_script,
        """
        cluster = make_cluster()
        runner = RayRunner(address=cluster.address, role="server", workers_per_node=1)
        result = make_nornir(6, runner=runner).run(report_node)
        report(cluster, runner, result)
        runner.close()
        ray.shutdown()
        cluster.shutdown()
        """,
    )
    assert report["failed"] is False
    assert report["gcs_address"] == report["cluster_address"]
    assert len(report["nodes"]) == 3, "the runner started a Ray of its own"
    driver = report["driver_node"]
    assert driver in report["nodes"]
    assert len(report["worker_nodes"]) == 2
    assert driver not in report["worker_nodes"]
    assert set(report["host_nodes"].values()) <= set(report["worker_nodes"])
    assert driver not in report["host_nodes"].values()


def test_role_worker_may_place_workers_on_the_driver_node(run_script: RunScript) -> None:
    report = _run(
        run_script,
        """
        cluster = make_cluster()
        runner = RayRunner(address=cluster.address, role="worker", workers_per_node=1)
        result = make_nornir(6, runner=runner).run(report_node)
        report(cluster, runner, result)
        runner.close()
        ray.shutdown()
        cluster.shutdown()
        """,
    )
    assert report["failed"] is False
    assert report["gcs_address"] == report["cluster_address"]
    assert len(report["nodes"]) == 3, "the runner started a Ray of its own"
    assert report["worker_nodes"] == report["nodes"]
    assert report["driver_node"] in report["worker_nodes"]
    assert set(report["host_nodes"].values()) <= set(report["worker_nodes"])


def test_role_server_with_only_the_driver_node_having_cpus_fails_before_any_host_starts(
    run_script: RunScript,
) -> None:
    report = _run(
        run_script,
        """
        cluster = make_cluster(worker_nodes=2, worker_cpus=0)
        runner = RayRunner(address=cluster.address, role="server", workers_per_node=1)
        try:
            make_nornir(2, runner=runner).run(report_node)
        except NoWorkerNodeError as error:
            report(cluster, runner, error=error)
        else:
            raise AssertionError("the run did not fail")
        runner.close()
        ray.shutdown()
        cluster.shutdown()
        """,
    )
    assert report["error"][0] == "NoWorkerNodeError"
    assert "'server'" in report["error"][1]
    assert report["cluster_address"] in report["error"][1]
    assert report["worker_nodes"] == []
    assert len(report["nodes"]) == 3, "the runner started a Ray of its own"
