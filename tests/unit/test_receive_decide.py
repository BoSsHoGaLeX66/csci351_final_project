import pytest

from .messages import message


@pytest.mark.parametrize("value", ["apple", False, 0, "", {"food": ["pear"]}])
def test_learn_and_repeat(node, value):
    for attempt in (1, 2):
        result = node.receive_decide(1, message("DECIDE", rank=1, value=value))
        assert type(node.decided_value) is type(value) and node.decided_value == value, (
            f"Decision lost or changed on delivery {attempt}"
        )
        assert result == [], "Receiving a decision should not keep circulating it"


@pytest.mark.parametrize("first, conflicting", [
    ("apple", "pear"), (False, "pear"), (0, "pear"), ("", "pear"),
    ([], "pear"), ({}, "pear"), (False, 0), (0, False), (1, True),
])
def test_conflicting_notification_cannot_replace_decision(node, first, conflicting):
    node.receive_decide(1, message("DECIDE", rank=1, value=first))
    try:
        node.receive_decide(2, message("DECIDE", counter=4, rank=2, value=conflicting))
    except ValueError:
        pass  # Reporting a conflict and silently ignoring it are both acceptable.
    assert type(node.decided_value) is type(first)
    assert node.decided_value == first
