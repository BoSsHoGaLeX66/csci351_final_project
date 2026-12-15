import pytest

from paxos.protocol import Ballot
from .messages import expect_message, message


@pytest.mark.parametrize("promised", [Ballot(-1, -1), Ballot(3, 2)])
def test_accept_request(node, promised):
    node.promised_ballot = promised
    result = node.receive_accept(2, message("ACCEPT", rank=2, value="apple"))
    reply = expect_message(result, 2, "ACCEPTED")
    expected = Ballot(3, 2)
    assert node.accepted_ballot == expected, "Acceptor did not record the requested ballot"
    assert node.accepted_value == "apple", "Acceptor did not retain the requested value"
    assert reply.get("ballot") == expected, "Acknowledgment refers to a different ballot"
    assert reply.get("value") == "apple", "Acknowledgment lost the accepted value"
    assert node.decided_value is None, "One local acceptance is insufficient for three ranks"


def test_late_accept_after_higher_promise(node):
    node.promised_ballot = Ballot(5, 1)
    result = node.receive_accept(2, message("ACCEPT", rank=2, value="pear"))
    reply = expect_message(result, 2, "REJECT")
    assert reply.get("promised_ballot") == Ballot(5, 1), "Missing higher promise"
    assert node.accepted_value is None, "A stale request was accepted"
    assert node.promised_ballot == Ballot(5, 1), "Higher promise was lost"
