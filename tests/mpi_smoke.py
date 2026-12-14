"""Exercise transport in a ring without importing Paxos."""

from mpi4py import MPI

from paxos.transport import Received, isend, receive


def main() -> None:
    comm = MPI.COMM_WORLD
    rank, size = comm.Get_rank(), comm.Get_size()
    if size < 2:
        raise SystemExit("Launch with at least two MPI ranks.")

    left, right = (rank - 1) % size, (rank + 1) % size
    request = isend(right, {"from": rank}, tag=7)
    message = receive()
    request.wait()
    assert message == Received(left, 7, {"from": left})

    # Keep replies from reaching a peer still in its wildcard receive.
    comm.Barrier()
    request = isend(left, None, tag=8)
    reply = receive(source=right, tag=8)
    request.wait()
    assert reply == Received(right, 8, None)
    comm.Barrier()
    if rank == 0:
        print(f"MPI transport passed on {size} ranks.")


if __name__ == "__main__":
    main()
