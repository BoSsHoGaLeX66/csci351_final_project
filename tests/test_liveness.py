"""Bounded progress once a single proposer has reliable communication."""

import pytest

from tests.network import Network

pytestmark = pytest.mark.usefixtures("no_backoff")


@pytest.mark.parametrize("size", [2, 4, 6, 10, 21])
def test_all_connected(size):
    net = Network(size, seed=7)
    net.propose(size - 1, "apple")
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("delay", [0, 1, 2, 3, 4, 5, 6])
def test_new_local_request_with_old_messages_pending(delay):
    net = Network()
    net.propose(0, "apple")
    net.run(limit=delay)
    net.propose(0, "pear")
    net.run()
    assert net.live <= net.learned.keys(), net.context()


@pytest.mark.parametrize("seed", [0, 1, 2, 85])
def test_explicit_request_after_contention(seed):
    net = Network(seed=seed)
    net.propose(0, "apple")
    net.propose(1, "pear")
    net.run(limit=4)
    net.run(group={0, 1})
    net.run()
    net.propose(2, "plum")
    net.run()
    assert net.live <= net.learned.keys(), net.context()


@pytest.mark.parametrize("external_retry", [False, True], ids=["automatic", "explicit"])
def test_one_active_proposer_after_crash(external_retry):
    net = Network()
    net.propose(2, "apple")
    net.run(group={1, 2}, limit=2)
    net.stop(2)
    # The stopped sender still has one delayed message for rank 0.
    assert not net.learned
    net.propose(0, "pear")
    net.run()
    if external_retry:
        net.propose(0, "pear")
        net.run()
    # Require progress under the indicated retry policy, without naming a winner.
    assert net.live <= net.learned.keys(), net.context()
