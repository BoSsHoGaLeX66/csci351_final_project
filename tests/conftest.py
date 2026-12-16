"""Timing controls for in-memory schedules only."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from paxos import protocol


@pytest.fixture
def no_backoff(monkeypatch):
    # Simulation advances by deliveries. Sleeping cannot change that order.
    monkeypatch.setattr(
        protocol, "asyncio", SimpleNamespace(sleep=AsyncMock(return_value=None))
    )
