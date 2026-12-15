"""Decisions under contention, delayed traffic and duplicate deliveries."""

import pytest

from tests.network import Network

pytestmark = pytest.mark.usefixtures("no_backoff")


@pytest.mark.parametrize("value", [False, 0, "", [], {}, "apple"])
def test_late_competitor_after_partial_learning(value):
    net = Network()
    net.propose(0, value)
    net.run(group={0, 1})
    net.expect_all(value, ranks={0, 1})
    assert 2 not in net.learned
    net.propose(2, "pear")
    net.run()
    net.expect_all(value)


@pytest.mark.parametrize("size", [2, 3, 4, 5])
@pytest.mark.parametrize("same_input", [True, False])
def test_every_rank_proposes(size, same_input):
    net = Network(size, seed=85)
    for rank in net.members:
        net.propose(rank, "apple" if same_input else rank)
    net.run()
    # Safety only. Further proposals exercise stability after any decision.
    for rank in net.members:
        net.propose(rank, "plum")
    net.run()


@pytest.mark.parametrize("delay", range(12))
def test_duplicate_next_delivery(delay):
    net = Network()
    net.propose(0, "apple")
    net.run(limit=delay)
    net.duplicate_next()
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("first", ["apple", 0, [], False])
def test_delayed_reply_after_other_group_learns(first):
    net = Network()
    net.propose(0, first)
    net.run(group={0, 2}, limit=5)
    assert not net.learned, net.context()
    net.propose(1, "pear")
    net.run(group={1, 2})
    net.expect_all("pear", ranks={1, 2})
    assert 0 not in net.learned
    net.run()
    net.expect_all("pear")
