"""Black-box single-decree tests. Network checks safety after every event."""

import pytest

from tests.network import Network

pytestmark = pytest.mark.usefixtures("no_backoff")


@pytest.mark.parametrize("size, proposer", [(1, 0), (3, 0), (3, 1), (3, 2), (5, 4), (7, 3)])
def test_one_proposer(size, proposer):
    net = Network(size)
    net.propose(proposer, "apple")
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("value", [0, False, "", b"\x00", -1, "🐾", [], {"food": ["apple", 0]}])
def test_value_round_trip(value):
    net = Network()
    net.propose(1, value)
    net.run()
    net.expect_all(value)


@pytest.mark.parametrize("size, stopped", [(3, (1,)), (3, (0,)), (5, (1,)), (5, (0, 3)), (7, (0, 1, 2))])
def test_live_majority_with_silent_peers(size, stopped):
    net = Network(size)
    net.stop(*stopped)
    net.propose(size - 1, "apple")
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("size", [3, 5, 7])
def test_isolated_minority_cannot_decide_then_links_recover(size):
    net = Network(size)
    minority = set(range(size // 2))
    net.propose(0, "apple")
    net.run(group=minority)
    assert not net.learned, f"Isolated minority {minority} decided.\n{net.context()}"
    net.run()
    net.expect_all("apple")


@pytest.mark.parametrize("seed", [None, 0, 1, 2, 3, 4, 5, 6, 7])
def test_interleaved_channels(seed):
    net = Network(5, seed=seed)
    net.propose(2, "pear")
    net.run()
    net.expect_all("pear")


@pytest.mark.parametrize("second", ["apple", "pear"])
def test_new_proposer_after_decision(second):
    net = Network()
    net.propose(0, "apple")
    net.run()
    net.expect_all("apple")
    net.propose(1, second)
    net.run()
    net.expect_all("apple")


def test_late_messages_after_majority_decides_and_proposer_stops():
    net = Network(5)
    majority = {0, 1, 2}
    net.propose(0, "apple")
    net.run(group=majority)
    net.expect_all("apple", ranks=majority)
    net.stop(0, 1)
    net.propose(4, "pear")
    net.run()
    net.expect_all("apple")


# Seed 85 with delay 6 exercises a late reply after all ranks have learned.
@pytest.mark.parametrize("seed", [None, 2, 5, 13, 85])
@pytest.mark.parametrize("delay", [0, 1, 3, 6])
def test_competing_proposals_preserve_safety(seed, delay):
    net = Network(seed=seed)
    net.propose(0, "apple")
    net.run(limit=delay)
    net.propose(1, "pear")
    # Contention need not terminate. Check every observed decision for safety.
    net.run()


@pytest.mark.parametrize("delay", [0, 1, 2, 4, 8])
def test_proposer_crash_with_in_flight_messages(delay):
    net = Network()
    net.propose(0, "apple")
    net.run(limit=delay)
    net.stop(0)
    net.propose(1, "pear")
    net.run()
    # A surviving proposer may need a retry. Check safety even if it stalls.
    net.check()


def test_independent_instances_do_not_share_state():
    first, second = Network(), Network()
    first.propose(0, "apple")
    first.run()
    first.expect_all("apple")
    second.check()
    second.propose(0, "pear")
    second.run()
    second.expect_all("pear")
    first.check()
