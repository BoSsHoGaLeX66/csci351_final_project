"""Permanent process stops with already-sent messages still in flight."""

import pytest

from tests.network import Network, same_value

pytestmark = pytest.mark.usefixtures("no_backoff")


@pytest.mark.parametrize("size, survivors", [(3, 2), (4, 3), (5, 3), (6, 4), (10, 6), (21, 11)])
def test_stop_before_any_send(size, survivors):
    net = Network(size)
    net.stop(*range(survivors, size))
    net.propose(0, "apple")
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("size", [2, 3, 4, 5, 6, 7])
def test_insufficient_survivors_from_start(size):
    net = Network(size)
    net.stop(*range(size // 2, size), allow_majority_loss=True)
    net.propose(0, "apple")
    net.run()
    assert not net.learned, net.context()


@pytest.mark.parametrize("delay", [2, 8])
def test_peer_stops_after_sending_a_reply(delay):
    net = Network()
    net.propose(0, "apple")
    net.run(limit=delay)
    assert any(src == 1 and dest == 0 for src, dest, _ in net.pending), net.context()
    net.stop(1)
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("delay", [1, 4, 7, 11, 15])
def test_staggered_peer_failures(delay):
    net = Network(5)
    net.propose(0, "apple")
    net.run(limit=delay)
    net.stop(1)
    net.run(limit=3)
    net.stop(2)
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("value", ["apple", False, 0, "", [], {"a": 1}])
def test_chosen_before_proposer_crashes_without_announcing(value):
    net = Network()
    net.propose(0, value)
    net.run(limit=8)
    # Pin this particular three-rank snapshot before relying on the schedule.
    assert not net.learned, net.context()
    a, b = net.nodes[0], net.nodes[1]
    assert a.accepted_ballot == b.accepted_ballot
    assert same_value(a.accepted_value, value) and same_value(b.accepted_value, value)
    assert net.nodes[2].accepted_value is None
    net.stop(0)
    net.propose(1, "pear")
    net.run(group={1, 2})  # Keep the stopped sender's last message delayed.
    net.expect_all(value)
    net.run()
    net.expect_all(value)
