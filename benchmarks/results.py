"""Shared experiment configuration and measurements, independent of MPI."""

from collections import Counter
from dataclasses import dataclass, field
from random import Random

KINDS = ("PREPARE", "PROMISE", "ACCEPT", "ACCEPTED", "REJECT", "DECIDE")


@dataclass
class Metrics:
    network: Counter = field(default_factory=Counter)
    local: int = 0
    processed: int = 0
    discarded: int = 0
    retries: int = 0
    failed: bool = False
    decision: str | None = None
    decision_ms: float | None = None
    last_event_ms: float = 0.0

    @property
    def outstanding(self):
        # Sum across ranks. A receiver may consume more messages than it sent.
        return sum(self.network.values()) + self.local - self.processed - self.discarded


def schedule(config):
    rng = Random(config["seed"])
    ranks = range(config["processes"])
    proposers = sorted(rng.sample(ranks, config["proposers"]))
    failures = {
        rank: rng.randint(config["fail_min"], config["fail_max"])
        for rank in rng.sample(ranks, config["failures"])
    }
    return proposers, failures


def summarize(config, reports, timed_out):
    proposers, schedule_by_rank = schedule(config)
    failed = [i for i, report in enumerate(reports) if report.failed]
    live = [r for r in reports if not r.failed]
    decided = [r for r in live if r.decision is not None]
    observed = {r.decision for r in reports if r.decision is not None}
    valid = {f"proposal_{rank}" for rank in proposers}
    counts = Counter()
    for report in reports:
        counts.update(report.network)
    network = sum(counts.values())
    local = sum(r.local for r in reports)

    if len(observed) > 1:
        status = "DISAGREEMENT"
    elif observed - valid:
        status = "INVALID_VALUE"
    elif not live:
        status = "NO_SURVIVORS"
    elif len(decided) == len(live):
        status = "SUCCESS"
    elif decided:
        status = "PARTIAL"
    elif timed_out:
        status = "TIMEOUT"
    else:
        status = "STALLED"

    success = status == "SUCCESS"
    return {
        **config,
        "proposer_ranks": proposers,
        "failure_schedule": schedule_by_rank,
        "failed_ranks": failed,
        "actual_failures": len(failed),
        "status": status,
        "consensus_reached": success,
        "timed_out": timed_out,
        "decided_survivors": len(decided),
        "decision": decided[0].decision if success else None,
        "network_messages": network,
        "local_messages": local,
        "logical_messages": network + local,
        "discarded": sum(r.discarded for r in reports),
        "retries": sum(r.retries for r in reports),
        "decision_ms": round(max(r.decision_ms for r in decided), 3)
        if success
        else None,
        "last_event_ms": round(max(r.last_event_ms for r in reports), 3),
        **{kind: counts[kind] for kind in KINDS},
    }
