import pytest

from paxos.protocol import Ballot, Paxos


@pytest.mark.parametrize("size, majority", [(1, 1), (3, 2), (5, 3), (7, 4), (2, 2), (4, 3), (6, 4), (10, 6), (21, 11)])
def test_initial_state(size, majority):
    node = Paxos(size - 1, size)
    assert node.id == size - 1, "Participant lost its assigned rank"
    assert node.quorum_size == majority, f"Wrong majority for {size} members"
    assert node.promises == {}, "A fresh participant should have an empty promise dictionary"
    assert node.acknowledgments == [], "A fresh participant should have an empty list of acceptor IDs"
    for ballot in (node.current_ballot, node.promised_ballot, node.accepted_ballot):
        assert isinstance(ballot, Ballot), f"Expected a named Ballot, got {ballot!r}"
    assert node.promised_ballot == Ballot(-1, -1), "Expected no prior promise"
    assert node.accepted_ballot == Ballot(-1, -1), "Expected no prior acceptance"
    assert node.decided_value is None, "Fresh participant already has a decision"
    assert node.accepted_value is None, "Fresh participant already accepted a value"


def test_independent_state():
    first, second = Paxos(0, 3), Paxos(1, 3)
    first.promises["2"] = (Ballot(), None)
    first.acknowledgments.append(1)
    assert not second.promises, "Promises leaked between participants"
    assert not second.acknowledgments, "Acknowledgments leaked between participants"
