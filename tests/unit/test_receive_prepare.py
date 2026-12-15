from paxos.protocol import Ballot
from .messages import expect_message, message


def test_fresh_prepare(node):
    result = node.receive_prepare(2, message("PREPARE", rank=2, value="pear"))
    reply = expect_message(result, 2, "PROMISE")
    expected = Ballot(3, 2)
    assert reply.get("ballot") == expected, "Promise did not identify the requested ballot"
    assert node.promised_ballot == expected, "Promise was sent but not remembered"
    assert node.accepted_value is None, "Prepare alone changed the accepted value"


def test_prepare_with_history(node):
    old = Ballot(1, 1)
    node.promised_ballot = old
    node.accepted_ballot = old
    node.accepted_value = "apple"
    result = node.receive_prepare(2, message("PREPARE", rank=2, value="pear"))
    reply = expect_message(result, 2, "PROMISE")
    assert reply.get("accepted_ballot") == old, "Promise omitted the previous accepted ballot"
    assert reply.get("accepted_value") == "apple", "Promise lost the previously accepted value"
    assert node.accepted_value == "apple", "Prepare overwrote the accepted value"


def test_lower_rank_breaks_counter_tie(node):
    node.promised_ballot = Ballot(3, 2)
    result = node.receive_prepare(1, message("PREPARE", rank=1, value="pear"))
    reply = expect_message(result, 1, "REJECT")
    assert node.promised_ballot == Ballot(3, 2), "Promise moved backward"
    assert reply.get("promised_ballot") == node.promised_ballot, "Reject omitted higher promise"
