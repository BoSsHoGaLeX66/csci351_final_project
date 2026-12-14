"""Student implementation space for a single consensus instance."""

# Each outgoing message is a (destination rank, payload) pair.
Outgoing = tuple[int, object]


class Paxos:
    """One local participant. The caller handles message delivery."""

    def __init__(self, rank: int, members: tuple[int, ...]) -> None:
        """What state does this participant need to remember between events?"""
        raise NotImplementedError

    def propose(self, value: object) -> list[Outgoing]:
        """What should happen when a local caller proposes a value?"""
        raise NotImplementedError

    def on_message(self, source: int, payload: object) -> list[Outgoing]:
        """How should this participant react to an incoming message?"""
        raise NotImplementedError
