import pytest

from paxos.protocol import Ballot, Paxos
from .messages import expect_ballot, expect_message


@pytest.mark.parametrize("value", ["apple", False, 0, "", [], {"food": ["pear"]}])
def test_first_proposal(node, value):
    payload = expect_message(node.propose(value), "broadcast", "PREPARE")
    assert payload.get("ballot") == node.current_ballot, "Sent and local ballots differ"
    counter, rank = expect_ballot(node.current_ballot)
    assert rank == node.id, "Wrong proposer rank"
    assert counter == node.counter > 0, "Invalid first counter"
    assert type(node.proposed_value) is type(value) and node.proposed_value == value, (
        "The original proposal was lost or changed"
    )
    assert node.decided_value is None, "A proposal alone cannot establish a decision"


def test_concurrent_proposers_have_distinct_ballots():
    a, b = Paxos(1, 3), Paxos(2, 3)
    a.propose("apple")
    b.propose("pear")
    assert expect_ballot(a.current_ballot) == Ballot(a.counter, 1), "Wrong rank for first proposer"
    assert expect_ballot(b.current_ballot) == Ballot(b.counter, 2), "Wrong rank for second proposer"
    assert a.current_ballot < b.current_ballot, "Higher rank should win a counter tie"


def test_new_round(proposer):
    proposer.promises["1"] = (Ballot(2, 1), "pear")
    proposer.acknowledgments.append(2)
    proposer.propose("apple")
    assert expect_ballot(proposer.current_ballot).counter > 3, "Second proposal reused an old ballot"
    assert proposer.promises == {}, "A fresh round should reset promises to an empty dictionary"
    assert proposer.acknowledgments == [], "A fresh round should reset the list of acceptor IDs"


def test_higher_local_promise(node):
    node.promised_ballot = Ballot(12, 2)
    node.propose("apple")
    assert expect_ballot(node.current_ballot).counter > 12, "Proposal trails a known higher promise"
    assert node.promised_ballot == Ballot(12, 2), "Proposing rewrote local acceptor history"


@pytest.mark.parametrize("decision", ["apple", False])
def test_already_decided(node, decision):
    node.decided_value = decision
    result = node.propose("pear")
    assert node.decided_value == decision, "New proposal overwrote the decision"
    assert result == [], f"Simulator expects [] for no outgoing messages, got {result!r}"


@pytest.mark.parametrize("counter", [2**31, 2**63, 10**100])
def test_large_counters(node, counter):
    node.counter = counter
    first = node.propose("apple")[1]["ballot"]
    second = node.propose("pear")[1]["ballot"]
    assert counter < first.counter < second.counter
