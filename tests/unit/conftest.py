import pytest

from paxos.protocol import Ballot, Paxos


@pytest.fixture
def node():
    """One fresh participant, with no simulator or MPI driver."""
    return Paxos(0, 3)


@pytest.fixture
def proposer(node):
    """Snapshot of a pending proposal without invoking propose()."""
    node.current_ballot = Ballot(3, 0)
    node.counter = 3
    node.proposed_value = "pear"
    return node
