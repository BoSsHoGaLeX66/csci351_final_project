"""MPI worker for a single trial. Start through benchmark.py."""

import asyncio
import json
import random
import sys
from time import monotonic

from mpi4py import MPI

from paxos import transport
from paxos.driver import Driver
from .demo import Demo
from .results import Metrics, schedule, summarize


class MeasuredDriver(Driver):
    """Count successful send initiations without counting MPI control traffic."""

    def __init__(self, comm):
        super().__init__(comm)
        self.metrics = Metrics()
        self.prepares = 0
        self.demo = None
        self._broadcasting = False

    def send(self, destination, payload):
        super().send(destination, payload)
        if destination == self.rank:
            self.metrics.local += 1
        else:
            self.metrics.network[payload["type"]] += 1
        if self.demo and not self._broadcasting:
            self.demo.message(f"rank {destination}", payload)

    def broadcast(self, payload):
        # Driver.broadcast calls self.send for the local copy. Trace the
        # broadcast once, including that copy, instead of duplicating it.
        if self.demo:
            if payload["type"] == "PREPARE":
                event = "RETRY" if self.prepares else "PROPOSE"
                self.demo.event(event, f"value={payload['value']}")
            self.demo.message("all", payload)
        self._broadcasting = True
        try:
            super().broadcast(payload)
        finally:
            self._broadcasting = False
        kind = payload["type"]
        self.metrics.network[kind] += self.size - 1
        if kind == "PREPARE":
            self.prepares += 1
            self.metrics.retries = self.prepares - 1

    def discard_one(self):
        """Keep MPI responsive without delivering anything to the participant."""
        self.cleanup_requests()
        if self.local_messages:
            self.local_messages.popleft()
        elif transport.try_receive(tag=0, comm=self.comm) is None:
            return False
        self.metrics.discarded += 1
        return True


async def run(config):
    comm = MPI.COMM_WORLD
    node = MeasuredDriver(comm)
    if node.size != config["processes"]:
        raise ValueError("MPI size differs from the requested process count")
    proposers, failures = schedule(config)
    trigger = failures.get(node.rank)
    report = node.metrics
    random.seed(f"{config['seed']}:{node.rank}")
    comm.Barrier()
    start = monotonic()
    deadline = start + config["timeout"]
    if config.get("demo"):
        node.demo = Demo(node.rank, start, **config["demo"])
    if node.rank in proposers:
        node.propose(f"proposal_{node.rank}")
    # All competing requests start before the first protocol delivery.
    comm.Barrier()
    while True:
        # Keep servicing traffic while other ranks finish their batches.
        # In particular, one participant sleeping during retry backoff should
        # not force every other participant to stop processing messages.
        checkpoint = None
        until = min(deadline, monotonic() + 0.005)
        while checkpoint is None or not checkpoint.Test():
            now = monotonic()
            if checkpoint is None and now >= until:
                checkpoint = comm.Ibarrier()
            if now >= deadline:
                checkpoint.Wait()
                break
            if report.failed:
                handled = node.discard_one()
            else:
                handled = await node.step()
                if handled:
                    report.processed += 1
                    if report.processed == trigger:
                        report.failed = True
                        await node.cancel_handlers()
                # A suspended handler may finish even on a step with no new delivery.
                if node.paxos.decided_value is not None and report.decision is None:
                    report.decision = node.paxos.decided_value
                    report.decision_ms = (monotonic() - start) * 1000
                    if node.demo:
                        node.demo.event("DECIDED", f"value={report.decision}")
                if node.demo and report.failed:
                    node.demo.event("FAILED", f"messages_processed={report.processed}")
            if handled:
                report.last_event_ms = (monotonic() - start) * 1000
            else:
                await asyncio.sleep(0.00005)

        # No rank advances the protocol during the measurement snapshot.
        pending = comm.allreduce(report.outstanding, op=MPI.SUM)
        timed_out = comm.bcast(monotonic() >= deadline if node.rank == 0 else None)
        if timed_out:
            if node.demo and node.rank == 0:
                node.demo.event("TIMEOUT", f"trial cutoff={config['timeout']}s")
            break
        if pending == 0:
            # An empty network can still have suspended handlers that will send.
            busy = comm.allreduce(bool(node.pending_handlers), op=MPI.LOR)
            if not busy or comm.allreduce(
                report.failed or report.decision is not None, op=MPI.LAND
            ):
                break

    # Freeze observations at cutoff. Drain in-flight sends without making
    # further protocol calls, including when the trial exceeded its deadline.
    elapsed_ms = (monotonic() - start) * 1000
    await node.cancel_handlers()
    reports = comm.gather(report, root=0)
    while pending:
        while node.discard_one():
            pass
        pending = comm.allreduce(report.outstanding, op=MPI.SUM)
    MPI.Request.Waitall(node.pending_requests)
    if node.rank == 0:
        settings = {k: v for k, v in config.items() if k != "demo"}
        result = summarize(settings, reports, timed_out)
        result["elapsed_ms"] = round(elapsed_ms, 3)
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    asyncio.run(run(json.loads(sys.argv[1])))
