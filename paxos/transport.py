"""Point-to-point messaging for Python objects."""

from dataclasses import dataclass

from mpi4py import MPI


@dataclass(frozen=True)
class Received:
    source: int
    tag: int
    payload: object


def isend(destination: int, payload: object, *, tag: int = 0,
          comm: MPI.Comm = MPI.COMM_WORLD) -> MPI.Request:
    """Start a send. Keep the request and wait for completion when safe."""
    return comm.isend(payload, dest=destination, tag=tag)


def broadcast(payload: object, *, tag: int = 0, include_self: bool = False,
              comm: MPI.Intracomm = MPI.COMM_WORLD) -> list[MPI.Request]:
    """Start one send per peer. Only the sender calls broadcast.

    Recipients use receive(). If including yourself, receive your own message
    before waiting for all the returned requests.
    """
    rank = comm.Get_rank()
    return [
        isend(dest, payload, tag=tag, comm=comm)
        for dest in range(comm.Get_size())
        if include_self or dest != rank
    ]


def receive(*, source: int = MPI.ANY_SOURCE, tag: int = MPI.ANY_TAG,
            comm: MPI.Comm = MPI.COMM_WORLD) -> Received:
    """Block for a matching message and preserve its actual source and tag."""
    status = MPI.Status()
    payload = comm.recv(source=source, tag=tag, status=status)
    return Received(status.Get_source(), status.Get_tag(), payload)


def try_receive(*, source: int = MPI.ANY_SOURCE, tag: int = MPI.ANY_TAG,
                comm: MPI.Comm = MPI.COMM_WORLD) -> Received | None:
    """Return None immediately if nothing matches, otherwise receive one object.

    The probe reserves the matching message. Completing its transfer may take
    time. A sender's None payload is wrapped in Received like any other value.
    """
    status = MPI.Status()
    message = comm.improbe(source=source, tag=tag, status=status)
    if message is None:
        return None
    return Received(status.Get_source(), status.Get_tag(), message.recv())
