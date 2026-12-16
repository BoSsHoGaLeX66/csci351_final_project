import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from .messages import message


@pytest.mark.parametrize("kind", ["PREPARE", "PROMISE", "ACCEPT", "ACCEPTED", "DECIDE", "REJECT"])
def test_route_to_one_handler(node, monkeypatch, kind):
    handlers = {}
    for name in dir(node):
        if name.startswith("receive_"):
            mock_type = AsyncMock if name == "receive_reject" else Mock
            handlers[name] = mock_type(return_value=[(2, {"test": name})])
            monkeypatch.setattr(node, name, handlers[name])
    payload = message(kind, rank=2)
    result = asyncio.run(node.on_recieve(2, payload))
    target = "receive_" + kind.lower()
    called = [name for name, handler in handlers.items() if handler.called]
    assert called == [target], f"{kind} should reach only {target}, reached {called}"
    handlers[target].assert_called_once_with(2, payload)
    assert result == handlers[target].return_value, f"Router lost the {kind} handler's output"


def test_unknown_message(node):
    with pytest.raises(ValueError):
        asyncio.run(node.on_recieve(1, message("UNKNOWN")))
    assert node.decided_value is None
