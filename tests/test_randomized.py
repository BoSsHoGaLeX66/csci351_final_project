"""Reproducible fault schedules and bounded enumeration of channel orders."""

from copy import deepcopy
import os
from random import Random

import pytest

from tests.network import Network

pytestmark = pytest.mark.usefixtures("no_backoff")

TIERS = {"quick": 32, "standard": 300, "extended": 5000, "stress": 50000}


@pytest.mark.parametrize("seed", range(TIERS[os.getenv("PAXOS_TIER", "quick")]))
def test_seeded_schedule(seed):
    rng = Random(seed)
    size = rng.choice([2, 3, 4, 5, 7])
    net = Network(size, seed=seed)
    participants = list(net.members)
    rng.shuffle(participants)
    values = ["apple", "pear", False, 0, "", ["plum"]]
    count = rng.randint(1, size)
    for rank in participants[:count]:
        net.propose(rank, rng.choice(values))
        net.run(limit=rng.randrange(7))

    group = set(rng.sample(participants, rng.randrange(1, size)))
    net.run(group=group, limit=rng.randrange(12))
    if net.pending and rng.choice([True, False]):
        net.duplicate_next()
    stopped = rng.sample(participants, rng.randint(0, (size - 1) // 2))
    if stopped:
        net.stop(*stopped)
    net.run(group=net.live - group, limit=rng.randrange(12))
    net.run()
    if count == 1 and participants[0] in net.live:
        net.expect_all(net.inputs[0])


def explore(net, remaining, crash, path=()):
    """Try every legal FIFO prefix, then finish each path in queue order."""
    heads = net.channel_heads()
    if remaining and heads:
        for channel in heads:
            branch = deepcopy(net)
            branch.deliver_from(channel)
            explore(branch, remaining - 1, crash, path + (channel,))
        return
    net.trace.append(f"prefix={path}")
    if crash:
        net.stop(0)
    net.run()


@pytest.mark.parametrize("depth", [1, 2, 3])
@pytest.mark.parametrize("crash", [False, True])
def test_competing_prefixes(depth, crash):
    net = Network()
    net.propose(0, "apple")
    net.propose(1, "pear")
    explore(net, depth, crash)
