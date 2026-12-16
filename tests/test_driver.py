"""Test driver plumbing independently of the student protocol."""

import asyncio
from unittest.mock import AsyncMock, Mock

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
    node.paxos.on_recieve = AsyncMock()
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


def test_proposal_dispatches_broadcast(participant):
    participant.paxos.propose.return_value = ("broadcast", "hello")
    participant.propose(False)
    participant.paxos.propose.assert_called_once_with(False)
    assert list(participant.local_messages) == [transport.Received(1, 0, "hello")]
    assert participant.comm.isend.call_count == 2, "Each peer should get one copy"


@pytest.mark.parametrize(
    "bad",
    [
        ("other", "data"),
        ("broadcast",),
        [(1, "local"), (3, "invalid")],
        [(0, "remote"), (2,)],
        None,
    ],
)
def test_dispatch_rejects_entire_invalid_batch(participant, bad):
    with pytest.raises(ValueError):
        participant.dispatch(bad)
    participant.comm.isend.assert_not_called()
    assert not participant.local_messages, "Invalid batch partially delivered"


def test_step_alternates_sources_and_dispatches_replies(participant, monkeypatch):
    participant.send(1, "first")
    participant.send(1, "second")
    receive = Mock(return_value=transport.Received(0, 0, "remote"))
    monkeypatch.setattr(transport, "try_receive", receive)
    handler = participant.paxos.on_recieve
    handler.side_effect = [[], [(2, "reply"), (1, "local reply")], []]
    with asyncio.Runner() as runner:
        for count in range(1, 4):
            assert runner.run(participant.step()), "Ready message was skipped"
            assert handler.await_count == count, (
                "Step should deliver exactly one message"
            )
    assert [call.args for call in handler.call_args_list] == [
        (1, "first"),
        (0, "remote"),
        (1, "second"),
    ], "Both queues should get a turn while maintaining local FIFO order"
    receive.assert_called_once_with(tag=0, comm=participant.comm)
    participant.comm.isend.assert_called_once_with("reply", dest=2, tag=0)
    assert list(participant.local_messages) == [transport.Received(1, 0, "local reply")]


def test_idle_step_cleans_up(participant, monkeypatch):
    monkeypatch.setattr(transport, "try_receive", Mock(return_value=None))
    participant.send(0, "hello")
    participant.pending_requests[0].Test.return_value = True
    assert asyncio.run(participant.step()) is False, "Idle polling reported a delivery"
    assert not participant.pending_requests, "Idle polling missed a completed send"
    participant.paxos.on_recieve.assert_not_called()


def test_run_survives_idle_poll_and_returns_false_decision(participant, monkeypatch):
    participant.paxos.decided_value = None
    receive = Mock(side_effect=[None, transport.Received(2, 0, "data"), None])
    monkeypatch.setattr(transport, "try_receive", receive)

    def record_result(source, payload):
        participant.paxos.decided_value = False
        return []

    participant.paxos.on_recieve.side_effect = record_result
    assert asyncio.run(participant.run()) is False, "False is a valid decision"
    assert not participant.running, "Running flag was left set after returning"


def test_run_honors_stop(participant):
    participant.paxos.decided_value = None
    participant.send(1, "stop")

    def request_stop(source, payload):
        participant.stop()
        return []

    participant.paxos.on_recieve.side_effect = request_stop
    assert asyncio.run(participant.run()) is None, (
        "Stopping should preserve an undecided state"
    )
    assert not participant.running


def test_run_resets_flag_on_error(participant):
    participant.send(1, "bad")
    participant.paxos.on_recieve.side_effect = ValueError("bad message")
    with pytest.raises(ValueError, match="bad message"):
        asyncio.run(participant.run())
    assert not participant.running, "An exception left the driver marked running"


def test_suspended_handler_allows_other_traffic(participant, monkeypatch):
    monkeypatch.setattr(transport, "try_receive", Mock(return_value=None))

    async def exercise():
        release = asyncio.Event()

        async def handler(source, payload):
            if payload == "slow":
                await release.wait()
            return [(2, payload)]

        participant.paxos.on_recieve.side_effect = handler
        participant.send(1, "slow")
        participant.send(1, "fast")
        assert await participant.step()
        assert len(participant.pending_handlers) == 1
        assert await participant.step()
        participant.comm.isend.assert_called_once_with("fast", dest=2, tag=0)
        release.set()
        assert not await participant.step(), (
            "Resuming a handler counted a second delivery"
        )
        assert not participant.pending_handlers
        assert [c.args[0] for c in participant.comm.isend.call_args_list] == [
            "fast",
            "slow",
        ]

    asyncio.run(asyncio.wait_for(exercise(), timeout=1))


def test_shutdown_cancels_suspended_handler(participant):
    async def exercise():
        async def handler(source, payload):
            await asyncio.Event().wait()

        participant.paxos.on_recieve.side_effect = handler
        participant.send(1, "slow")
        assert await participant.step()
        (task,) = participant.pending_handlers
        await participant.cancel_handlers()
        assert task.cancelled(), "An old handler could still send after shutdown"
        assert not participant.pending_handlers
        participant.comm.isend.assert_not_called()

    asyncio.run(asyncio.wait_for(exercise(), timeout=1))
