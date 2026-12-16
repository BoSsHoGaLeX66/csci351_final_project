import asyncio

from paxos.protocol import Ballot
from .messages import expect_ballot, expect_message, message


def test_reject_from_previous_round(proposer):
    result = asyncio.run(
        proposer.receive_reject(
            1, message("REJECT", counter=1, promised_ballot=Ballot(2, 2))
        )
    )
    assert result == [], "Obsolete rejection restarted an unrelated round"
    assert proposer.current_ballot == Ballot(3, 0), (
        "Old rejection changed active ballot"
    )
    assert proposer.decided_value is None, "A rejection produced a decision"


def test_higher_promise_reported(proposer, no_backoff):
    result = asyncio.run(
        proposer.receive_reject(1, message("REJECT", promised_ballot=Ballot(7, 2)))
    )
    assert proposer.decided_value is None, "A rejection produced a decision"
    assert proposer.accepted_value is None, "Remote rejection changed local acceptance"
    if result != []:
        retry = expect_message(result, "broadcast", "PREPARE")
        assert expect_ballot(retry.get("ballot")) > Ballot(7, 2), (
            "Retry still trails the reported promise"
        )
