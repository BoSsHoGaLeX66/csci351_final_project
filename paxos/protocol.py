"""Student implementation space for a single consensus instance."""

from math import floor
from typing import NamedTuple
from random import randint
import time
import asyncio

# Each outgoing message is a (destination rank, payload) pair.
Outgoing = tuple[int, object]


class Ballot(NamedTuple):
    """Ordered by counter first, then by proposer rank."""

    counter: int = -1
    rank: int = -1


class Paxos:
    """One rank acting as proposer, acceptor, and learner for a single decree."""

    def __init__(self, rank: int, members: int) -> None:
        """What state does this participant need to remember between events?"""
        self.id = rank
        self.quorum_size = floor(members / 2) + 1

        # Proposer state
        self.counter = 0
        self.current_ballot = Ballot()
        self.proposed_value = None
        self.promises = {}
        self.acknowledgments = []
        self.quorum_response = False
        self.rejects = 0

        # Acceptor state
        self.promised_ballot = Ballot()
        self.accepted_ballot = Ballot()
        self.accepted_value = None

        # Learner state
        self.decided_value = None

    def propose(self, value: object) -> list[Outgoing] | tuple | None:
        """What should happen when a local caller proposes a value?"""
        if self.decided_value is not None:
            return []

        self.counter = max(self.counter, self.promised_ballot.counter) + 1
        self.current_ballot = Ballot(self.counter, self.id)
        self.proposed_value = value

        self.promises = {}
        self.acknowledgments = []
        self.quorum_response = False

        message = {
            "ballot": self.current_ballot,
            "value": self.proposed_value,
            "type": "PREPARE",
        }

        return ("broadcast", message)

    async def on_recieve(
        self, source: int, payload: dict
    ) -> list[Outgoing] | tuple | None:
        """Route an incoming message to its receive_* handler."""
        msg_type = payload["type"]

        match msg_type:
            case "PREPARE":
                return self.receive_prepare(source, payload)

            case "PROMISE":
                return self.receive_promise(source, payload)

            case "ACCEPT":
                return self.receive_accept(source, payload)

            case "ACCEPTED":
                return self.receive_accepted(source, payload)

            case "REJECT":
                message = await self.receive_reject(source, payload)
                return message

            case "DECIDE":
                return self.receive_decide(source, payload)

        raise ValueError(f"Unkown message type {msg_type}")

    def receive_prepare(self, source: int, payload: dict) -> list[Outgoing]:
        """Handle a PREPARE message from source."""
        if payload["ballot"] < self.promised_ballot:
            message = {
                "ballot": payload["ballot"],
                "promised_ballot": self.promised_ballot,
                "type": "REJECT",
            }

            return [(source, message)]

        self.promised_ballot = payload["ballot"]

        message = {
            "ballot": payload["ballot"],
            "accepted_ballot": self.accepted_ballot,
            "accepted_value": self.accepted_value,
            "type": "PROMISE",
        }

        return [(source, message)]

    def receive_promise(self, source: int, payload: dict) -> tuple | list:
        """Handle a PROMISE message from source."""
        if self.current_ballot != payload["ballot"]:
            return []

        self.promises[str(source)] = (
            payload["accepted_ballot"],
            payload["accepted_value"],
        )

        if len(self.promises) >= self.quorum_size and not self.quorum_response:
            self.quorum_response = True
            highest_ballot = (Ballot(-1, -1), -1)
            for promise in self.promises.values():
                if promise[0] > highest_ballot[0]:
                    highest_ballot = promise

            if highest_ballot[0] != Ballot():
                self.proposed_value = highest_ballot[1]

            message = {
                "ballot": self.current_ballot,
                "value": self.proposed_value,
                "type": "ACCEPT",
            }

            return ("broadcast", message)

        return []

    def receive_accept(self, source: int, payload: dict) -> list[Outgoing]:
        """Handle an ACCEPT request from source."""
        if payload["ballot"] >= self.promised_ballot:
            self.promised_ballot = payload["ballot"]
            self.accepted_value = payload["value"]
            self.accepted_ballot = payload["ballot"]

            message = {
                "ballot": self.accepted_ballot,
                "value": self.accepted_value,
                "type": "ACCEPTED",
            }

            return [(source, message)]

        message = {
            "ballot": payload["ballot"],
            "promised_ballot": self.promised_ballot,
            "type": "REJECT",
        }

        return [(source, message)]

    def receive_accepted(self, source: int, payload: dict) -> list[Outgoing] | tuple:
        """Handle an ACCEPTED notification from source."""
        if payload["ballot"] != self.current_ballot:
            return []

        if payload["value"] != self.proposed_value:
            return []

        if source not in self.acknowledgments:
            self.acknowledgments.append(source)

        if len(self.acknowledgments) >= self.quorum_size and self.decided_value is None:
            self.decided_value = self.proposed_value

            message = {
                "ballot": self.current_ballot,
                "value": self.proposed_value,
                "type": "DECIDE",
            }

            return ("broadcast", message)

        return []

    def receive_decide(self, source: int, payload: dict) -> list[Outgoing]:
        """Handle a DECIDE message from source."""
        if self.decided_value is not None:
            if self.decided_value != payload["value"]:
                raise ValueError(
                    f"{self.id} already decided {self.decided_value}"
                    f"and recieved decision value {payload['value']}"
                )

        self.decided_value = payload["value"]

        return []

    async def receive_reject(
        self, source: int, payload: dict
    ) -> list[Outgoing] | tuple | None:
        """Handle a REJECT message from source."""
        self.counter = max(self.counter, payload["ballot"].counter)

        if payload["ballot"] == self.current_ballot and self.decided_value is None:
            self.rejects += 1
            rand_delay = randint(50, 500) * 2**self.rejects
            await asyncio.sleep(rand_delay / 10000)

            self.counter = max(self.counter, payload["promised_ballot"].counter)

            return self.propose(self.proposed_value)

        return []
