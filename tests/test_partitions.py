"""Communication restricted to groups, then restored."""

import pytest

from tests.network import Network

pytestmark = pytest.mark.usefixtures("no_backoff")


@pytest.mark.parametrize("size, connected", [
    (2, 2), (3, 2), (4, 3), (5, 3), (6, 4), (7, 4), (10, 6), (21, 11),
])
def test_connect_one_more_peer(size, connected):
    net = Network(size)
    net.propose(0, "apple")
    net.run(group=set(range(connected - 1)))
    assert not net.learned, net.context()
    group = set(range(connected))
    net.run(group=group)
    net.expect_all("apple", ranks=group)
    assert set(net.learned) == group
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("size", [2, 4, 6, 10])
def test_even_split_with_two_proposers(size):
    net = Network(size)
    left = set(range(size // 2))
    net.propose(0, "apple")
    net.propose(size - 1, "pear")
    net.run(group=left)
    net.run(group=net.live - left)
    assert not net.learned, net.context()
    net.run()  # Only safety is required during contention.


@pytest.mark.parametrize("delay", [1, 3, 6, 8, 11])
def test_shift_partition_during_proposal(delay):
    net = Network(5)
    net.propose(0, "apple")
    net.run(group={0, 1, 2}, limit=delay)
    net.propose(4, "pear")
    net.run(group={2, 3, 4})
    net.run()
