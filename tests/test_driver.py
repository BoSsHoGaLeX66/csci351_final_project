"""Test driver plumbing independently of the student protocol."""

from unittest.mock import Mock

import pytest

from paxos import driver, transport


@pytest.fixture
def participant(monkeypatch):
    comm = Mock()
    comm.Get_rank.return_value = 1
    comm.Get_size.return_value = 3
    factory = Mock()
    monkeypatch.setattr(driver, "Paxos", factory)
    node = driver.Driver(comm)
    factory.assert_called_once_with(1, 3)
    return node


def test_local_fifo(participant):
    data = {"items": [1]}
    participant.send(1, data)
    data["items"].clear()
    participant.send(1, None)
    assert list(participant.local_messages) == [
        transport.Received(1, 0, {"items": [1]}),
        transport.Received(1, 0, None),
    ], "Local delivery should preserve send order and snapshot mutable values"
    participant.comm.isend.assert_not_called()


@pytest.mark.parametrize("rank", [-1, 3, True, "broadcast"])
def test_invalid_destination(participant, rank):
    with pytest.raises(ValueError, match="Expected a rank"):
        participant.send(rank, "hello")
    participant.comm.isend.assert_not_called()


def test_remote_send_and_cleanup(participant):
    first, second = Mock(), Mock()
    participant.comm.isend.side_effect = [first, second]
    participant.send(0, "hello")
    participant.comm.isend.assert_called_once_with("hello", dest=0, tag=0)
    participant.send(2, "bye")
    first.Test.return_value = False
    second.Test.return_value = True
    participant.cleanup_requests()
    assert participant.pending_requests == [first], "Keep only incomplete sends"
    first.Test.return_value = True
    participant.cleanup_requests()
    assert not participant.pending_requests, "Completed send was retained"


def test_broadcast_and_stop(participant):
    participant.running = True
    requests = [Mock(), Mock()]
    participant.comm.isend.side_effect = requests
    participant.broadcast("hello")
    participant.stop()
    assert not participant.running, "stop should clear the local running flag"
    assert participant.pending_requests == requests, "stop dropped outstanding sends"
    assert list(participant.local_messages) == [transport.Received(1, 0, "hello")]
    assert [c.kwargs["dest"] for c in participant.comm.isend.call_args_list] == [0, 2]
