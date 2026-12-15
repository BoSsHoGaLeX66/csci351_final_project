"""Check the simulator with a recording endpoint that performs no consensus."""

import pytest

from tests.network import Network


class Recorder:
    def __init__(self, rank, members):
        self.member_count = members
        self.decided_value = None
        self.received = []

    def on_recieve(self, source, payload):
        self.received.append((source, payload))
        return []


def test_each_node_receives_integer_member_count():
    net = Network(5, factory=Recorder)
    for rank, node in net.nodes.items():
        assert type(node.member_count) is int and node.member_count == 5, (
            f"Rank {rank} expected integer member count 5, got {node.member_count!r}"
        )


def test_broadcast_from_propose_includes_sender_and_copies_payload():
    class Broadcaster(Recorder):
        def propose(self, value):
            return ("broadcast", value)

    net = Network(factory=Broadcaster)
    net.propose(1, {"items": [42]})
    net.run()
    for rank, node in net.nodes.items():
        assert node.received == [(1, {"items": [42]})], (
            f"Rank {rank} expected one independent copy from rank 1"
        )
        node.received[0][1]["items"].clear()


def test_broadcast_respects_partitions_and_stopped_ranks():
    net = Network(factory=Recorder)
    net.stop(2)
    net.emit(0, ("broadcast", "hello"))
    net.run(group={0})
    assert net.nodes[0].received == [(0, "hello")], "Sender missed its own broadcast"
    assert not net.nodes[1].received, "Broadcast crossed the partition"
    net.run()
    assert net.nodes[1].received == [(0, "hello")], "Delayed broadcast was lost"
    assert not net.nodes[2].received, "Stopped rank received a broadcast"


def test_delayed_delivery_and_sender_crash():
    net = Network(factory=Recorder, seed=4)
    payload = ["first"]
    net.emit(0, [(1, payload), (1, ["second"]), (2, ["other"])])
    payload.clear()
    net.run(group={0, 2})
    assert not net.nodes[1].received, "A message crossed the partition"
    assert net.nodes[2].received == [(0, ["other"])], "Connected peer missed delivery"
    net.stop(0)
    net.emit(1, [(0, "late")])
    net.run()
    assert net.nodes[1].received == [(0, ["first"]), (0, ["second"])], (
        "Queued messages lost their original contents, source, or order"
    )
    assert not net.nodes[0].received, "A stopped rank received a message"


def test_crash_limit():
    net = Network(5, factory=Recorder)
    net.stop(0, 1)
    with pytest.raises(AssertionError, match="exceed the crash budget"):
        net.stop(2)


@pytest.mark.parametrize("rank, value, error", [
    (0, None, "forgot"),
    (0, "pear", "changed"),
    (1, "pear", "Disagreement"),
    (1, "plum", "unproposed"),
])
def test_invalid_observations_are_detected(rank, value, error):
    net = Network(factory=Recorder)
    net.inputs.extend(["apple", "pear"])
    net.nodes[0].decided_value = "apple"
    net.check()
    net.nodes[rank].decided_value = value
    with pytest.raises(AssertionError, match=error):
        net.check()


@pytest.mark.parametrize("output, error", [
    (None, "Expected a list"),
    (("broadcast",), "Expected a list.*broadcast"),
    ([(1,)], "Expected .*payload"),
    ([(3, "data")], "unknown rank"),
])
def test_malformed_output_is_reported(output, error):
    net = Network(factory=Recorder)
    with pytest.raises(AssertionError, match=error):
        net.emit(0, output)


def test_duplicate_has_independent_payload_and_keeps_fifo():
    net = Network(factory=Recorder)
    net.emit(0, [(1, ["first"]), (1, ["last"])])
    net.duplicate_next()
    net.run(limit=1)
    net.nodes[1].received[0][1].clear()
    net.run()
    assert net.nodes[1].received == [(0, []), (0, ["first"]), (0, ["last"])]


def test_explicit_majority_loss_keeps_stop_validation():
    net = Network(factory=Recorder)
    with pytest.raises(AssertionError, match="repeated"):
        net.stop(1, 1, allow_majority_loss=True)
    net.stop(0, 1, allow_majority_loss=True)
    assert net.live == {2}
    with pytest.raises(AssertionError, match="repeated"):
        net.stop(0, allow_majority_loss=True)


def test_channel_heads_respect_group_and_fifo():
    net = Network(factory=Recorder)
    net.emit(0, [(1, "first"), (1, "second"), (2, "other")])
    net.emit(1, [(0, "reverse")])
    assert net.channel_heads({0, 1}) == {(0, 1): 0, (1, 0): 3}
    net.run(limit=1)
    assert net.channel_heads() == {(0, 1): 0, (0, 2): 1, (1, 0): 2}
    net.deliver_from((1, 0))
    assert net.nodes[0].received == [(1, "reverse")]
    assert net.nodes[1].received == [(0, "first")]


def test_stopped_learners_still_constrain_agreement():
    net = Network(factory=Recorder)
    net.inputs.extend(["apple", "pear"])
    net.nodes[0].decided_value = "apple"
    net.check()
    net.stop(0)
    net.nodes[1].decided_value = "pear"
    with pytest.raises(AssertionError, match="Disagreement"):
        net.check()


@pytest.mark.parametrize("first, changed", [(False, 0), (0, False), (1, True)])
def test_type_change_detected_even_when_values_compare_equal(first, changed):
    net = Network(factory=Recorder)
    net.inputs.append(first)
    net.nodes[0].decided_value = first
    net.check()
    net.nodes[0].decided_value = changed
    with pytest.raises(AssertionError, match="changed"):
        net.check()
