"""MPI communication for one local Paxos participant."""

import asyncio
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
        self._prefer_local = True
        self.pending_handlers: list[asyncio.Task] = []

    def propose(self, value: object) -> None:
        """Submit a value and dispatch the resulting traffic without waiting."""
        outgoing = self.paxos.propose(value)
        if outgoing is not None:
            self.dispatch(outgoing)

    async def run(self) -> object | None:
        """Process events until stopped or locally decided and idle.

        A local decision does not imply global termination. Keep the driver
        alive for any outstanding requests and late traffic after return.
        """
        self.running = True
        try:
            while self.running:
                if not await self.step():
                    if self.paxos.decided_value is not None:
                        break
                    await asyncio.sleep(0.0001)
            return self.paxos.decided_value
        finally:
            self.running = False
            await self.cancel_handlers()
            self.cleanup_requests()

    async def cancel_handlers(self) -> None:
        """Cancel suspended deliveries at local shutdown, failure, or trial cutoff."""
        tasks, self.pending_handlers = self.pending_handlers, []
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
            for task in tasks:
                if not task.cancelled():
                    task.result()

    async def step(self) -> bool:
        """Start at most one delivery. A suspended handler leaves the inbox available.

        True counts a new delivery only. Resuming a delayed handler does not
        consume another message. All steps must run on the same event loop.
        """
        self.cleanup_requests()
        message = None
        if not self.local_messages or not self._prefer_local:
            message = transport.try_receive(tag=0, comm=self.comm)
        if message is not None:
            self._prefer_local = True
        elif self.local_messages:
            message = self.local_messages.popleft()
            self._prefer_local = False

        if message is not None:
            handler = self.paxos.on_recieve(message.source, message.payload)
            self.pending_handlers.append(asyncio.create_task(handler))

        if self.pending_handlers:
            # Give each handler a turn without waiting for its backoff timer.
            await asyncio.sleep(0)
            for task in self.pending_handlers.copy():
                if task.done():
                    self.pending_handlers.remove(task)
                    outgoing = task.result()
                    if outgoing is not None:
                        self.dispatch(outgoing)
        return message is not None

    def dispatch(self, outgoing: DispatchResult) -> None:
        """Validate a complete batch before sending any of its messages."""
        if isinstance(outgoing, tuple) and len(outgoing) == 2 and outgoing[0] == "broadcast":
            self.broadcast(outgoing[1])
            return
        if not isinstance(outgoing, list):
            raise ValueError(f"Expected a list or ('broadcast', payload), got {outgoing!r}")

        for item in outgoing:
            if not isinstance(item, tuple) or len(item) != 2:
                raise ValueError(f"Expected (destination, payload), got {item!r}")
            self._validate_rank(item[0])
        for destination, payload in outgoing:
            self.send(destination, payload)

    def _validate_rank(self, destination: int) -> None:
        if type(destination) is not int or not 0 <= destination < self.size:
            raise ValueError(f"Expected a rank in [0, {self.size}), got {destination!r}")

    def send(self, destination: int, payload: object) -> None:
        """Queue a local copy or start a remote send on this communicator."""
        self._validate_rank(destination)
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
