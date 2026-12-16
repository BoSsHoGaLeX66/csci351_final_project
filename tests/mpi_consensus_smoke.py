"""Run one proposal through the real MPI driver on all ranks."""

import asyncio

from paxos.driver import Driver


async def main():
    node = Driver()
    if node.rank == 0:
        node.propose(False)
    decision = await node.run()
    assert decision is False, f"Rank {node.rank} returned {decision!r}, expected False"
    assert not node.running, f"Rank {node.rank} still marked running"
    node.comm.Barrier()
    # In this single-proposer experiment all replies have now been issued.
    while await node.step():
        pass
    assert not node.pending_requests, f"Rank {node.rank} still has pending sends"
    node.comm.Barrier()
    if node.rank == 0:
        print(f"Single-proposer consensus passed on {node.size} ranks.")


if __name__ == "__main__":
    asyncio.run(main())
