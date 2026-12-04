"""Address helpers of `nornir_ray.cluster` that need no running Ray (research R9; spec story 4, scenario 6)."""

from __future__ import annotations

import pytest

from nornir_ray.cluster import connect_failure_reason, same_address, split_address
from nornir_ray.errors import NOT_A_NODE_REASON


@pytest.mark.parametrize(
    ("address", "expected"),
    [
        ("10.0.0.1:6379", ("10.0.0.1", 6379)),
        ("ray-head.example:6379", ("ray-head.example", 6379)),
        ("[::1]:6379", ("::1", 6379)),
        ("10.0.0.1", None),
        ("10.0.0.1:port", None),
        (":6379", None),
    ],
)
def test_split_address(address: str, expected: tuple[str, int] | None) -> None:
    assert split_address(address) == expected


def test_same_string_is_the_same_address() -> None:
    assert same_address("10.0.0.1:6379", "10.0.0.1:6379")


def test_different_port_is_another_address() -> None:
    assert not same_address("10.0.0.1:6379", "10.0.0.1:6380")


def test_localhost_and_loopback_ip_are_the_same_address() -> None:
    assert same_address("localhost:6379", "127.0.0.1:6379")


def test_different_remote_hosts_are_different_addresses() -> None:
    assert not same_address("10.255.255.1:6379", "10.255.255.2:6379")


def test_no_local_node_error_gives_the_not_a_node_reason() -> None:
    error = RuntimeError(
        "No node info found matching attributes: '10.0.0.5' when trying to resolve node to connect to."
    )
    assert connect_failure_reason(error) == NOT_A_NODE_REASON


def test_other_connect_error_gives_its_type_and_message() -> None:
    assert connect_failure_reason(ConnectionError("timed out")) == "ConnectionError: timed out"
