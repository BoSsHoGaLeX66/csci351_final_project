"""MPI communication for one local Paxos participant."""

from collections import deque
from copy import deepcopy
from typing import Literal

from mpi4py import MPI

from . import transport
from .protocol import Outgoing, Paxos

DispatchResult = list[Outgoing] | tuple[Literal["broadcast"], object]


class Driver:
    """Own the local participant, its FIFO inbox, and unfinished MPI sends."""

    def __init__(self, comm: MPI.Intracomm = MPI.COMM_WORLD) -> None:
        self.comm = comm
        self.rank = comm.Get_rank()
        self.size = comm.Get_size()
        self.paxos = Paxos(self.rank, self.size)
        self.pending_requests: list[MPI.Request] = []
        self.local_messages: deque[transport.Received] = deque()
        self.running = False

    def propose(self, value: object) -> None:
        """Submit one application value to the local participant.

        Paxos.propose owns proposal semantics. Its result describes outgoing
        traffic for dispatch, even when there are no messages to send.
        What should the caller expect to know when this method returns?
        """
        message = self.paxos.propose(value)

        if message:
            self.broadcast(message[0])

    def run(self) -> object | None:
        """Run the event loop and return the local decision, if any, on exit.

        Consider how running, step(), and stop() interact. An idle step says
        nothing about messages still in flight. What evidence would let the
        group shut down safely? Who will keep receiving while sends finish?
        The team owns the distributed termination design.
        """
        raise NotImplementedError("Driver.run is for the team to implement")

    def step(self) -> bool:
        """Process at most one message. Return True only for a delivered message.

        Both local_messages and transport.try_receive(comm=self.comm) provide
        Received objects. The latter consumes a matching message. How will
        you avoid losing a message or starving either source of traffic?

        The participant's entry point is on_recieve(source, payload). Its
        output uses the dispatch contract. Consider when cleanup_requests()
        should run, including on iterations with no incoming traffic.
        """
        raise NotImplementedError("Driver.step is for the team to implement")

    def dispatch(self, outgoing: DispatchResult) -> None:
        """Interpret a delivery request without inspecting the payload.

        The simulator accepts ("broadcast", payload) for all ranks, a list
        of (destination, payload) pairs for targeted sends, and [] for silence.
        The delivery helpers are send() and broadcast(). How should malformed
        output be reported, especially if only part of a list is invalid?
        """
        raise NotImplementedError("Driver.dispatch is for the team to implement")

    def send(self, destination: int, payload: object) -> None:
        """Queue a local copy or start a remote send on this communicator."""
        if type(destination) is not int or not 0 <= destination < self.size:
            raise ValueError(
                f"Expected a rank in [0, {self.size}), got {destination!r}"
            )
        if destination == self.rank:
            self.local_messages.append(
                transport.Received(self.rank, 0, deepcopy(payload))
            )
        else:
            request = transport.isend(destination, payload, comm=self.comm)
            self.pending_requests.append(request)

    def broadcast(self, payload: object) -> None:
        """Queue one local copy and start one send to each other rank."""
        self.send(self.rank, payload)
        self.pending_requests.extend(transport.broadcast(payload, comm=self.comm))

    def cleanup_requests(self) -> None:
        """Release completed sends without waiting for unfinished requests."""
        self.pending_requests = [req for req in self.pending_requests if not req.Test()]

    def stop(self) -> None:
        """Request local loop exit. This leaves all queued messages and sends intact."""
        self.running = False
