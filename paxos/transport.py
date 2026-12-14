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


def receive(*, source: int = MPI.ANY_SOURCE, tag: int = MPI.ANY_TAG,
            comm: MPI.Comm = MPI.COMM_WORLD) -> Received:
    """Block for a matching message and preserve its actual source and tag."""
    status = MPI.Status()
    payload = comm.recv(source=source, tag=tag, status=status)
    return Received(status.Get_source(), status.Get_tag(), payload)
