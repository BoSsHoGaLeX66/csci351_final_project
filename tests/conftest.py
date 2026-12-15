"""Timing controls for in-memory schedules only."""

from unittest.mock import Mock

import pytest

from paxos import protocol


@pytest.fixture
def no_backoff(monkeypatch):
    # Simulation advances by deliveries. Sleeping cannot change that order.
    monkeypatch.setattr(protocol, "time", Mock(spec=["sleep"]))
