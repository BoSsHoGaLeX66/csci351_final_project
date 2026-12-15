"""Example wire format for handler tests. No protocol transitions here."""


from paxos.protocol import Ballot


def message(kind, counter=3, rank=0, **fields):
    return {"type": kind, "ballot": Ballot(counter, rank), **fields}


def expect_message(result, destination, kind):
    if destination == "broadcast":
        assert isinstance(result, tuple) and len(result) == 2, (
            f"Expected ('broadcast', {kind} payload), got {result!r}"
        )
        dest, payload = result
    else:
        assert isinstance(result, list) and len(result) == 1, (
            f"Expected one {kind} reply to rank {destination}, got {result!r}"
        )
        assert isinstance(result[0], tuple) and len(result[0]) == 2, (
            f"Expected a (rank, payload) pair for {kind}, got {result!r}"
        )
        dest, payload = result[0]
    assert dest == destination, f"{kind} went to {dest!r}, expected {destination!r}"
    assert isinstance(payload, dict) and payload.get("type") == kind, (
        f"Expected a {kind} dictionary, got {payload!r}"
    )
    for field in ("ballot", "accepted_ballot", "promised_ballot"):
        if field in payload:
            expect_ballot(payload[field])
    return payload


def expect_ballot(ballot):
    assert isinstance(ballot, Ballot), (
        f"Expected Ballot(counter, rank), got {ballot!r}"
    )
    assert all(type(part) is int for part in ballot), (
        f"Ballot counter and rank must be integers, got {ballot!r}"
    )
    return ballot
