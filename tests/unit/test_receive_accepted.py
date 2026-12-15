from .messages import expect_message, message


def test_repeated_sender(proposer):
    for attempt in (1, 2):
        result = proposer.receive_accepted(1, message("ACCEPTED", value="pear"))
        assert result == [], f"One sender triggered traffic on delivery {attempt}"
        assert proposer.decided_value is None, "Repeated sender caused premature decision"
        assert proposer.acknowledgments == [1], f"Expected rank 1 exactly once after delivery {attempt}"


def test_delayed_acknowledgment(proposer):
    result = proposer.receive_accepted(2, message("ACCEPTED", counter=1, value="apple"))
    assert result == [], "Stale acknowledgment triggered traffic"
    assert proposer.acknowledgments == [], "Stale acknowledgment counted in the current round"
    assert proposer.decided_value is None, "Stale acknowledgment caused a decision"


def test_two_distinct_senders(proposer):
    proposer.receive_accepted(1, message("ACCEPTED", value="pear"))
    result = proposer.receive_accepted(2, message("ACCEPTED", value="pear"))
    ids = proposer.acknowledgments
    assert isinstance(ids, list) and all(type(rank) is int for rank in ids), (
        f"Expected a list of integer process IDs, got {ids!r}"
    )
    assert sorted(ids) == [1, 2], "Expected ranks 1 and 2 exactly once each"
    payload = expect_message(result, "broadcast", "DECIDE")
    assert payload.get("value") == "pear", "DECIDE lost the acknowledged value"


def test_wrong_value_for_current_round(proposer):
    result = proposer.receive_accepted(1, message("ACCEPTED", value="apple"))
    assert result == []
    assert not proposer.acknowledgments
    assert proposer.decided_value is None


def test_same_value_from_previous_round(proposer):
    result = proposer.receive_accepted(1, message("ACCEPTED", counter=2, value="pear"))
    assert result == []
    assert not proposer.acknowledgments
    assert proposer.decided_value is None
