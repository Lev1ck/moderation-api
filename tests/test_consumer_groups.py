import pytest
from aiokafka.coordinator.protocol import ConsumerProtocolMemberAssignment
from aiokafka.protocol.admin import DescribeGroupsResponse_v2

from scripts.capture_consumer_groups import GROUP, TOPIC, stable_assignments


@pytest.mark.parametrize("state, partitions, expected", [
    ("Stable", [0, 1, 2], {"worker-0": [0], "worker-1": [1], "worker-2": [2]}),
    ("Stable", [0, 0, 2], None),
    ("Stable", [0, 1], None),
    ("PreparingRebalance", [0, 1, 2], None),
    ("Empty", [], None),
])
def test_stable_assignments(state, partitions, expected):
    members = [
        (
            f"worker-{i}", "client", "localhost", b"",
            ConsumerProtocolMemberAssignment(0, [(TOPIC, [partition])], b"").encode(),
        )
        for i, partition in enumerate(partitions)
    ]
    response = DescribeGroupsResponse_v2(0, [(0, GROUP, state, "consumer", "range", members)])
    response = DescribeGroupsResponse_v2.decode(response.encode())
    assert stable_assignments([response]) == expected
