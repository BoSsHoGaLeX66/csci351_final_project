"""Benchmark accounting tests. The CLI regression tests launch real MPI jobs."""

import csv
import json

import pytest

from benchmark import append_csv, launch, parse_args
from benchmarks.results import KINDS, Metrics, schedule, summarize


def config(**changes):
    return dict(
        {
            "processes": 3,
            "proposers": 1,
            "failures": 0,
            "seed": 42,
            "fail_min": 1,
            "fail_max": 2,
            "timeout": 5,
        },
        **changes,
    )


def test_failure_limits():
    with pytest.raises(SystemExit):
        parse_args(["-n", "4", "-p", "2", "-f", "2"])
    args = parse_args(["-n", "4", "-p", "2", "-f", "2", "--allow-over-quorum"])
    assert args.failures == 2


@pytest.mark.parametrize(
    "extra",
    [
        ["--fail-min", "0"],
        ["-p", "4"],
        ["--trials", "0"],
        ["--timeout", "nan"],
        ["--fail-max", "0"],
        ["-f", "-1"],
    ],
)
def test_invalid_settings(extra):
    with pytest.raises(SystemExit):
        parse_args(["-n", "3", "-p", "1", *extra])


def test_schedule_is_repeatable_and_proposers_can_fail():
    settings = config(proposers=3, failures=2)
    proposers, triggers = schedule(settings)
    assert schedule(settings) == (proposers, triggers)
    assert len(triggers) == 2 and set(triggers) <= set(proposers)
    assert all(1 <= threshold <= 2 for threshold in triggers.values())


def test_decisions_before_failure_still_count():
    reports = [
        Metrics(decision="proposal_1", failed=True),
        Metrics(decision="proposal_2"),
        Metrics(),
    ]
    result = summarize(config(proposers=3), reports, False)
    assert result["status"] == "DISAGREEMENT"
    assert not result["consensus_reached"]


@pytest.mark.parametrize("timed_out, status", [(False, "STALLED"), (True, "TIMEOUT")])
def test_no_decision(timed_out, status):
    result = summarize(config(), [Metrics() for _ in range(3)], timed_out)
    assert result["status"] == status
    assert not result["consensus_reached"]


def test_partial_and_invalid_results():
    reports = [Metrics(decision="proposal_2"), Metrics(), Metrics()]
    assert summarize(config(proposers=3), reports, True)["status"] == "PARTIAL"
    reports[0].decision = "unproposed"
    assert summarize(config(), reports, False)["status"] == "INVALID_VALUE"


def test_baseline_and_csv(tmp_path):
    result = launch(config(failures=1, fail_min=100, fail_max=100))
    assert result["actual_failures"] == 0, "Unreached trigger was counted as a crash"
    assert result["consensus_reached"]
    assert result["network_messages"] == 10
    assert result["local_messages"] == 5
    assert result["logical_messages"] == 15
    assert result["REJECT"] == 0
    assert sum(result[k] for k in KINDS) == 10
    path = tmp_path / "runs.csv"
    append_csv(path, result)
    append_csv(path, result)
    with path.open() as file:
        rows = list(csv.DictReader(file))
    assert len(rows) == 2, (
        "Appending a trial should preserve previous rows and one header"
    )
    assert json.loads(rows[0]["failure_schedule"]) == result["failure_schedule"]


def test_all_proposers_fail_after_one_message():
    result = launch(config(proposers=3, failures=3, fail_max=1))
    assert result["status"] == "NO_SURVIVORS"
    assert result["failed_ranks"] == [0, 1, 2]
    assert not result["consensus_reached"]
    assert result["PREPARE"] == 6, (
        "Initial broadcasts must include sends to failed peers"
    )
    assert result["discarded"] == result["logical_messages"] - 3


def test_empty_network_waits_for_async_handler(monkeypatch, capsys):
    """A delayed reply can be the only remaining work at a checkpoint."""
    import asyncio
    from benchmarks import experiment

    class DelayedParticipant:
        decided_value = None

        def propose(self, value):
            return [(0, value)]

        async def on_recieve(self, source, payload):
            await asyncio.sleep(0.02)
            self.decided_value = payload
            return []

    monkeypatch.setattr("paxos.driver.Paxos", lambda rank, size: DelayedParticipant())
    asyncio.run(experiment.run(config(processes=1)))
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "SUCCESS", "Snapshot ignored a suspended handler"
    assert result["local_messages"] == 1, "Resuming a task counted a second delivery"


def test_live_demo_and_trace(capfd):
    baseline = launch(config())
    assert "PROPOSE" not in capfd.readouterr().err, "Normal trials must stay quiet"
    for trace in (False, True):
        result = launch(config(demo={"trace": trace}))
        events = capfd.readouterr().err
        assert result.keys() == baseline.keys(), "Demo changed the CSV schema"
        assert result["network_messages"] == 10, "Tracing changed the send count"
        value = result["decision"]
        proposer = result["proposer_ranks"][0]
        assert f"rank {proposer}  PROPOSE  value={value}" in events, events
        for rank in range(3):
            assert events.count(f"rank {rank}  DECIDED  value={value}") == 1, events
        assert events.count("PREPARE  -> all") == int(trace), events
        assert events.count("PROMISE  -> rank") == (3 if trace else 0), events
        assert "\033" not in events, "Redirected demo output should be plain text"


def test_demo_crash_events(capfd):
    result = launch(config(proposers=3, failures=1, fail_max=1, demo={"trace": False}))
    events = capfd.readouterr().err
    assert events.count("FAILED") == 1, events
    assert f"rank {result['failed_ranks'][0]}  FAILED" in events, events
    for rank in range(3):
        assert f"rank {rank}  PROPOSE  value=proposal_{rank}" in events, events
