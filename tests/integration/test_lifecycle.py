"""Ray lifetime in role `both` (spec story 1, scenarios 2 and 3; FR-011; edge cases).

Each scenario runs in its own Python process, so the runner sees a process where Ray is not
running yet, and the test can check what is left once the process exits. A script prints the
address of its Ray's GCS as `GCS=<host>:<port>`; Ray is gone once that address refuses TCP
connections.
"""

from __future__ import annotations

import re
import socket
import subprocess
import textwrap
import time
from collections.abc import Callable

RunScript = Callable[..., subprocess.CompletedProcess[str]]

PRELUDE = textwrap.dedent(
    """
    import sys
    import ray
    from sim import tasks
    from sim.inventory import make_nornir
    from nornir_ray import RayRunner

    def gcs():
        print("GCS=" + ray.get_runtime_context().gcs_address, flush=True)

    def run(runner, task=tasks.return_value, **params):
        result = make_nornir(2, runner=runner).run(task, **params)
        assert not result.failed, {host: multi[0].result for host, multi in result.items()}
    """
)


def _script(body: str) -> str:
    return PRELUDE + textwrap.dedent(body)


def _gcs_address(output: str) -> tuple[str, int]:
    match = re.search(r"^GCS=(.+):(\d+)$", output, re.MULTILINE)
    assert match, f"the script printed no GCS address:\n{output}"
    return match.group(1), int(match.group(2))


def _accepts_connections(address: tuple[str, int]) -> bool:
    try:
        with socket.create_connection(address, timeout=1):
            return True
    except OSError:
        return False


def _assert_ray_gone(address: tuple[str, int], within: float = 30.0) -> None:
    deadline = time.monotonic() + within
    while _accepts_connections(address):
        assert time.monotonic() < deadline, f"Ray at {address} is still running"
        time.sleep(0.5)


def _check(completed: subprocess.CompletedProcess[str]) -> str:
    assert completed.returncode == 0, f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    return completed.stdout


def test_first_run_starts_local_ray_and_it_is_gone_after_exit(run_script: RunScript) -> None:
    output = _check(
        run_script(
            _script(
                """
                assert not ray.is_initialized()
                runner = RayRunner(workers_per_node=1)
                run(runner)
                print("initialized", ray.is_initialized())
                gcs()
                """
            )
        )
    )
    assert "initialized True" in output
    _assert_ray_gone(_gcs_address(output))


def test_close_stops_owned_ray_and_is_idempotent(run_script: RunScript) -> None:
    output = _check(
        run_script(
            _script(
                """
                runner = RayRunner(workers_per_node=1)
                run(runner)
                gcs()
                runner.close()
                print("after close", ray.is_initialized())
                runner.close()
                print("after second close", ray.is_initialized())
                """
            )
        )
    )
    assert "after close False" in output
    assert "after second close False" in output
    _assert_ray_gone(_gcs_address(output))


def test_owned_ray_stops_when_the_last_open_runner_closes(run_script: RunScript) -> None:
    output = _check(
        run_script(
            _script(
                """
                first = RayRunner(workers_per_node=1)
                second = RayRunner(workers_per_node=1)
                run(first)
                run(second)
                gcs()
                first.close()
                print("after first close", ray.is_initialized())
                run(second)
                second.close()
                print("after second close", ray.is_initialized())
                """
            )
        )
    )
    assert "after first close True" in output
    assert "after second close False" in output
    _assert_ray_gone(_gcs_address(output))


def test_ray_started_by_the_script_is_used_and_left_running(run_script: RunScript) -> None:
    output = _check(
        run_script(
            _script(
                """
                ray.init(address="local", include_dashboard=False)
                before = ray.get_runtime_context().gcs_address
                runner = RayRunner(workers_per_node=1)
                run(runner)
                print("same ray", ray.get_runtime_context().gcs_address == before)
                runner.close()
                print("after close", ray.is_initialized())
                ray.shutdown()
                """
            )
        )
    )
    assert "same ray True" in output
    assert "after close True" in output


def test_exit_during_a_run_stops_owned_ray(run_script: RunScript) -> None:
    started = time.monotonic()
    completed = run_script(
        _script(
            """
            import os
            import signal
            import threading
            import time

            def interrupt():
                deadline = time.monotonic() + 60
                while not runner.worker_ids:
                    assert time.monotonic() < deadline, "the run never started its workers"
                    time.sleep(0.1)
                time.sleep(2)
                gcs()
                os.kill(os.getpid(), signal.SIGINT)

            runner = RayRunner(workers_per_node=1)
            threading.Thread(target=interrupt, daemon=True).start()
            try:
                run(runner, tasks.block, seconds=60)
            except KeyboardInterrupt:
                print("interrupted", flush=True)
            sys.exit(0)
            """
        ),
        timeout=110,
    )
    output = _check(completed)
    assert "interrupted" in output
    assert time.monotonic() - started < 50, "the process waited for the run to end"
    _assert_ray_gone(_gcs_address(output))


def test_local_ray_started_by_an_async_first_run_outlives_the_event_loop(run_script: RunScript) -> None:
    # The first async run starts Ray from a thread of the event loop's executor; `asyncio.run`
    # stops that thread when it returns. Ray's processes must keep running after it.
    output = _check(
        run_script(
            _script(
                """
                import asyncio

                runner = RayRunner(workers_per_node=1)

                async def first():
                    result = await make_nornir(2, runner=runner).arun(tasks.areturn_value, value=1)
                    assert not result.failed

                asyncio.run(first())
                run(runner)
                run(RayRunner(workers_per_node=1))
                print("second run passed")
                gcs()
                """
            ),
            timeout=90,
        )
    )
    assert "second run passed" in output
    _assert_ray_gone(_gcs_address(output))


def test_local_ray_started_by_a_background_first_run_outlives_its_thread(run_script: RunScript) -> None:
    # `nr.submit` runs the first run in a thread that ends with the run.
    output = _check(
        run_script(
            _script(
                """
                runner = RayRunner(workers_per_node=1)
                handle = make_nornir(2, runner=runner).submit(tasks.return_value, value=1)
                assert not handle.result().failed
                handle = None
                import gc, time
                gc.collect()
                time.sleep(2)
                run(runner)
                print("second run passed")
                gcs()
                """
            ),
            timeout=90,
        )
    )
    assert "second run passed" in output
    _assert_ray_gone(_gcs_address(output))


def test_interrupt_during_a_sync_run_cancels_the_calls_on_the_workers(run_script: RunScript) -> None:
    # After Ctrl-C on the driver, each worker stops the task at its next checkpoint and ends the
    # call, instead of running it to its end (60 seconds here).
    output = _check(
        run_script(
            _script(
                """
                import os
                import signal
                import threading
                import time

                def interrupt():
                    deadline = time.monotonic() + 60
                    while not runner.worker_ids:
                        assert time.monotonic() < deadline, "the run never started its workers"
                        time.sleep(0.1)
                    time.sleep(2)
                    os.kill(os.getpid(), signal.SIGINT)

                runner = RayRunner(workers_per_node=1)
                threading.Thread(target=interrupt, daemon=True).start()
                try:
                    run(runner, tasks.checkpoint_loop, iterations=600, interval=0.1)
                except KeyboardInterrupt:
                    print("interrupted", flush=True)
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    active = sum(status.active_calls for status in runner._pool.statuses().values())
                    if active == 0:
                        break
                    time.sleep(0.2)
                print("active calls", active, flush=True)
                runner.close()
                """
            ),
            timeout=110,
        )
    )
    assert "interrupted" in output
    assert "active calls 0" in output
