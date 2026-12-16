"""Deterministic point-to-point delivery for single-instance tests."""

import asyncio
from inspect import isawaitable
from collections import deque
from copy import deepcopy
from random import Random

import pytest

from paxos.protocol import Paxos


def same_value(left, right):
    # Python equates False with 0, but a decision should preserve the input type.
    return type(left) is type(right) and left == right


def read_decision(node):
    """Adapt this one observation if the class uses another learner API."""
    assert hasattr(node, "decided_value"), (
        "Cannot observe decisions. Expose decided_value (None until learned) "
        "or update read_decision in tests/network.py."
    )
    return node.decided_value


class Network:
    def __init__(self, size=3, *, seed=None, factory=Paxos):
        self.members = tuple(range(size))
        self.live = set(self.members)
        self.pending = []
        self.inputs = []
        self.learned = {}
        self.trace = deque(maxlen=10)
        self.random = Random(seed) if seed is not None else None
        self.nodes = {}
        for rank in self.members:
            self.nodes[rank] = self.call(rank, factory, rank, size)
        self.check()

    def context(self):
        return (f"live={sorted(self.live)}, inputs={self.inputs!r}, "
                f"learned={self.learned!r}, pending={len(self.pending)}\n"
                + "\n".join(self.trace))

    def call(self, rank, method, *args):
        self.trace.append(f"rank {rank}: {method.__name__}{args!r}")
        try:
            result = method(*args)
            return asyncio.run(result) if isawaitable(result) else result
        except NotImplementedError:
            reason = f"{method.__qualname__} is still a stub at rank {rank}."
        except Exception as exc:
            raise AssertionError(f"Participant raised {exc!r}\n{self.context()}") from exc

        pytest.fail(f"{reason} Cannot check consensus.\n{self.context()}", pytrace=False)

    def check(self):
        for rank in sorted(self.live):
            value = read_decision(self.nodes[rank])
            if rank in self.learned:
                assert same_value(value, self.learned[rank]), (
                    f"Rank {rank} changed or forgot its decision to {value!r}.\n{self.context()}"
                )
            elif value is not None:
                assert any(same_value(value, item) for item in self.inputs), (
                    f"Rank {rank} learned an unproposed value {value!r}.\n{self.context()}"
                )
                assert all(same_value(value, old) for old in self.learned.values()), (
                    f"Disagreement: rank {rank} learned {value!r}.\n{self.context()}"
                )
                self.learned[rank] = deepcopy(value)

    def emit(self, rank, outgoing):
        if isinstance(outgoing, tuple) and len(outgoing) == 2 and outgoing[0] == "broadcast":
            outgoing = [(dest, outgoing[1]) for dest in self.members]
        assert isinstance(outgoing, list), (
            f"Expected a list of messages or ('broadcast', payload), "
            f"got {outgoing!r}.\n{self.context()}"
        )
        for item in outgoing:
            assert isinstance(item, tuple) and len(item) == 2, (
                f"Expected (destination, payload), got {item!r}.\n{self.context()}"
            )
            dest, payload = item
            assert type(dest) is int and dest in self.members, (
                f"Rank {rank} sent to unknown rank {dest!r}.\n{self.context()}"
            )
            if dest in self.live:
                self.pending.append((rank, dest, deepcopy(payload)))
        self.check()

    def propose(self, rank, value):
        assert rank in self.live, f"Cannot propose at stopped rank {rank}"
        self.inputs.append(deepcopy(value))
        self.emit(rank, self.call(rank, self.nodes[rank].propose, deepcopy(value)))

    def duplicate_next(self):
        """Copy the head of the FIFO queue, preserving per-channel order."""
        assert self.pending, self.context()
        self.pending.insert(1, deepcopy(self.pending[0]))

    def stop(self, *ranks, allow_majority_loss=False):
        assert len(set(ranks)) == len(ranks) and set(ranks) <= self.live, (
            f"Invalid or repeated stop: {ranks}"
        )
        assert allow_majority_loss or len(self.live) - len(ranks) > len(self.members) // 2, (
            f"Stopping {ranks} would exceed the crash budget.\n{self.context()}"
        )
        self.live.difference_update(ranks)
        # Messages already sent by a stopped rank can still arrive.
        self.pending = [msg for msg in self.pending if msg[1] in self.live]
        self.trace.append(f"stopped {ranks}")

    def channel_heads(self, group=None):
        """Map eligible FIFO channels to their first pending delivery."""
        first = {}
        for index, (src, dest, _) in enumerate(self.pending):
            if group is None or (src in group and dest in group):
                first.setdefault((src, dest), index)
        return first

    def _deliver(self, index):
        src, dest, payload = self.pending.pop(index)
        self.emit(dest, self.call(dest, self.nodes[dest].on_recieve, src, payload))

    def deliver_from(self, channel):
        """Deliver one message without skipping earlier traffic on this channel."""
        self._deliver(self.channel_heads()[channel])

    def run(self, *, group=None, limit=500):
        """Deliver up to limit events, optionally only within one connected group."""
        for _ in range(limit):
            first = self.channel_heads(group)
            if not first:
                return
            index = (self.random.choice(list(first.values())) if self.random
                     else next(iter(first.values())))
            self._deliver(index)

    def expect_all(self, value, *, ranks=None):
        expected = self.live if ranks is None else ranks
        for rank in sorted(expected):
            assert same_value(self.learned.get(rank), value), (
                f"Rank {rank} did not learn {value!r} within the delivery budget.\n"
                f"{self.context()}"
            )
