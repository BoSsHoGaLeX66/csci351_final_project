"""Exercise driver communication across ranks without running the protocol."""

from time import monotonic

from paxos.driver import Driver
from paxos.transport import Received, try_receive


def main():
    node = Driver()
    assert try_receive(comm=node.comm) is None, "Expected an empty communicator"
    node.comm.Barrier()
    node.broadcast(None)
    assert list(node.local_messages) == [Received(node.rank, 0, None)], (
        f"Rank {node.rank} expected one local broadcast copy"
    )
    missing = set(range(node.size)) - {node.rank}
    deadline = monotonic() + 10
    while missing or node.pending_requests:
        assert monotonic() < deadline, (
            f"Rank {node.rank} timed out with {missing=} and "
            f"{len(node.pending_requests)} unfinished sends"
        )
        message = try_receive(tag=0, comm=node.comm)
        if message is not None:
            assert message.source in missing, f"Unexpected sender: {message!r}"
            assert message.payload is None, f"Unexpected payload: {message!r}"
            missing.remove(message.source)
        node.cleanup_requests()
    node.comm.Barrier()
    if node.rank == 0:
        print(f"Driver communication passed on {node.size} ranks.")


if __name__ == "__main__":
    main()
