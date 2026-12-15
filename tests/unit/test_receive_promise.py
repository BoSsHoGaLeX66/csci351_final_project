import pytest

from paxos.protocol import Ballot
from .messages import expect_message, message


def test_one_promise_and_duplicate(proposer):
    for attempt in (1, 2):
        result = proposer.receive_promise(1, message("PROMISE", accepted_ballot=Ballot(-1, -1), accepted_value=None))
        assert result == [], f"One sender triggered outgoing traffic on delivery {attempt}"
        assert proposer.promises == {"1": (Ballot(), None)}, (
            f"Expected one (ballot, value) pair for sender 1 after delivery {attempt}"
        )


def test_stale_promise(proposer):
    result = proposer.receive_promise(2, message("PROMISE", counter=1, accepted_ballot=Ballot(-1, -1),
                                                accepted_value=None))
    assert result == [], "Old promise triggered new traffic"
    assert proposer.promises == {}, "Old promise changed the current round's promise dictionary"


def test_two_fresh_promises(proposer):
    proposer.receive_promise(1, message("PROMISE", accepted_ballot=Ballot(-1, -1), accepted_value=None))
    result = proposer.receive_promise(2, message("PROMISE", accepted_ballot=Ballot(-1, -1), accepted_value=None))
    payload = expect_message(result, "broadcast", "ACCEPT")
    assert payload.get("value") == "pear", "Proposal changed despite empty acceptor histories"
    assert payload.get("ballot") == Ballot(3, 0), "Wrong ballot in ACCEPT"
    assert proposer.decided_value is None, "Promises alone produced a decision"


def test_promises_keyed_by_sender(proposer):
    proposer.receive_promise(1, message("PROMISE", accepted_ballot=Ballot(2, 2),
                                        accepted_value="apple"))
    assert proposer.promises == {"1": (Ballot(2, 2), "apple")}, (
        "Expected sender 1 to retain the accepted ballot from rank 2 and its value"
    )
    assert isinstance(proposer.promises["1"][0], Ballot), "Expected a named Ballot"


@pytest.mark.parametrize("order", [(1, 2), (2, 1)])
def test_history_in_either_order(proposer, order):
    reports = {
        1: message("PROMISE", accepted_ballot=Ballot(2, 2), accepted_value="apple"),
        2: message("PROMISE", accepted_ballot=Ballot(1, 1), accepted_value="plum"),
    }
    first, second = order
    proposer.receive_promise(first, reports[first])
    result = proposer.receive_promise(second, reports[second])
    payload = expect_message(result, "broadcast", "ACCEPT")
    assert payload.get("value") == "apple", "Newer acceptance was lost"
