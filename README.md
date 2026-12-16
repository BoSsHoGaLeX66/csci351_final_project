# CSCI 351 · Paxos with Python and MPI

Our first goal is to implement consensus on one value and explain why it
works. The team tests its Paxos class in a single-process simulator and with MPI. Performance experiments come later, followed by a possible replicated
virtual pet.

## Run the transport check

Use Python 3.10 or newer and an MPI installation such as MPICH or Open MPI.
Use the launcher from the same MPI installation as mpi4py. From the repository
root, run

```sh
python3 -m pip install -r requirements.txt
mpiexec -n 3 python3 -m tests.mpi_smoke
```

Expect `MPI transport passed on 3 ranks.` Each process sends a Python object
to its right-hand neighbor and sends a reply in the opposite direction.
The check also verifies broadcasts with and without sender delivery. It exercises no Paxos code.

## Where code belongs

| File | Responsibility |
| --- | --- |
| [paxos/transport.py](paxos/transport.py) | Send and receive Python objects and expose MPI metadata. |
| [paxos/protocol.py](paxos/protocol.py) | Student-owned Paxos state and decisions for one participant. |
| [tests/mpi_smoke.py](tests/mpi_smoke.py) | Runnable example of the messaging helpers. |

Each MPI rank hosts one `Paxos(rank, members)` instance and acts as a
proposer, acceptor, and learner. Call `propose(value)` for a local proposal.
Deliver an incoming message through `on_recieve(source, payload)`, where
`source` is the sender's rank. The team will implement dispatch to one of
six handlers in [protocol.py](paxos/protocol.py).

- `receive_prepare` and `receive_promise`
- `receive_accept` and `receive_accepted`
- `receive_decide` and `receive_reject`

Each handler takes `(source, payload)`. The proposal, dispatch, and handler
methods can return `("broadcast", payload)` directly to the simulator for
delivery to every live rank, including the sender. The simulator queues a
separate copy for each rank. For targeted sends, return a list of outgoing
`(destination, payload)` pairs. An empty
list means no sends. The message format remains open.

This interface lets you test the same participant with a hand-written sequence
of inputs or with the MPI driver. In a test, you control the delivery order
and can inspect the outgoing messages after each event.

## MPI driver

[Driver](paxos/driver.py) owns one participant per rank. A caller submits
a value with `propose(value)`. Each rank uses `await driver.run()` to process messages
until it has a local decision and an idle poll, or until `stop()` is called.
The return value is the local decision, with `None` for an undecided stop.
Without a proposal or a stop request the loop can wait indefinitely.

`dispatch()` validates targeted sends and handles broadcasts. The sender
queues its own copy locally. `await driver.step()` starts at most one delivery, alternating
between the local FIFO queue and MPI tag 0 when both have traffic. It also
checks outstanding sends for completion. Run all steps on the same asyncio
event loop. Each delivery has its own task so sleeping retries leave the
inbox available. A step returns True for a new delivery only. A resumed
handler can still produce outgoing traffic on a step that returns False.
When manually stepping a driver, use `await driver.cancel_handlers()` at
shutdown. See [the MPI example](tests/mpi_consensus_smoke.py).

A local return can leave late replies or unfinished sends. The single-proposer
smoke test uses a barrier and continues stepping to drain available replies.
That check assumes all ranks participate. General distributed termination
remains a separate project task.

Run the infrastructure checks from the project root with uv.

```sh
uv run pytest -q tests/test_driver.py tests/test_network.py
uv run mpiexec -n 3 .venv/bin/python -m tests.mpi_smoke
uv run mpiexec -n 3 .venv/bin/python -m tests.mpi_driver_smoke
```

Run the real single-proposer consensus check with a time limit.

```sh
timeout 20s uv run mpiexec -n 3 .venv/bin/python -m tests.mpi_consensus_smoke
```

## Messaging

- `try_receive()` returns `None` if no matching message is available.
  Otherwise it consumes one message and returns a `Received` object.


- `isend(destination, payload, tag=0)` starts a send. Keep the returned request
  until completion. When peers send to each other, give them a chance to
  receive before calling `request.wait()`. Waiting immediately on every send
  can deadlock. Completion alone does not tell you the peer processed the message.
- `broadcast(payload, tag=0)` starts a send to every other rank. Only the
  sender calls it. Peers use the usual `receive()`. Keep the returned list
  of requests and call `wait()` on each when safe. Use `include_self=True`
  to also receive a local copy, then receive it before waiting.
- `receive()` blocks until a message arrives and returns an object with
  `source`, `tag`, and `payload`. Use `receive(source=2, tag=7)` to wait for
  a specific sender and tag. All transport helpers accept an optional `comm=` argument.

## First design discussion

Sketch a three-process trace on paper. What information does each participant
know locally? Which events could arrive in a different order? What must remain
true if two participants propose different values? Use your answers to design
the message types and write the first protocol tests.

For later profiling, keep timing in the driver and count messages at the
transport boundary. Define the start and end of a decision before comparing
latency and message counts across process counts. Record the MPI version and
whether ranks share a host so the measurements are reproducible.

## Run the single-instance tests

From the repository root, use one Python process. The simulator delivers
messages in memory without launching MPI.

```sh
python3 -m pip install -r requirements-dev.txt
python3 -m pytest -q
```

Run `python3 -m pytest -xv tests/test_paxos.py` to stop at the first protocol
failure. The failure report includes the recent calls, live ranks, proposals,
and observed decisions. The parameter IDs identify the schedule to replay.
Run `python3 -m pytest -q tests/test_network.py` to check the simulator alone.

The provisional tests assume one participant per rank, each able to propose
and learn. They read `decided_value` through `read_decision` in
[tests/network.py](tests/network.py), reserving `None` for undecided.
The simulator distinguishes values by Python type as well as equality, so
learning `False` and then `0` counts as a change.

By default, permanent stops must leave a majority alive. Tests that deliberately
lose a majority use `allow_majority_loss=True`.
It preserves messages already sent to live peers and can delay communication
between groups. Seeded schedules vary delivery across channels while keeping
each source-destination pair in order. Every event checks that decisions
come from proposals, agree across ranks, and remain stable.

Each call to `run()` defaults to at most 500 deliveries. A shorter prefix
can isolate a particular failure window. The simulator does not model real
time. It completes one handler per delivery with the async delay mocked
out. The driver tests and MPI experiments exercise concurrent handlers.

### Coverage and replay

```sh
uv run pytest -q --cov=paxos --cov-branch --cov-report=term-missing
PAXOS_TIER=standard uv run pytest -q tests/test_randomized.py
PAXOS_TIER=standard uv run pytest -v 'tests/test_randomized.py::test_seeded_schedule[123]'
uv run pytest -v 'tests/test_paxos.py::test_competing_proposals_preserve_safety[6-85]'
```

`PAXOS_TIER` selects the number of seeded schedules. Use `quick` (default, 32),
`standard` (300), `extended` (5,000), or `stress` (50,000). Each tier starts at
seed zero. Replay a failure using its pytest ID and the same tier. In addition,
the suite explores every legal per-channel FIFO order for the first one,
two and three deliveries of a three-rank contest. It finishes each prefix in
queue order with and without a proposer crash.

| Test file | What the checks establish |
| --- | --- |
| `test_safety.py` | Stability under late traffic, contention and adjacent duplicate deliveries |
| `test_partitions.py` | Insufficient participation, exact majority, equal splits and changing connectivity |
| `test_crashes.py` | Permanent stops, delayed replies and a chosen value that nobody has learned yet |
| `test_liveness.py` | Bounded progress with reliable communication and a single active proposer |
| `test_randomized.py` | Seeded faults and bounded exploration of delivery orders |

Contention and random crashes generally check only observed decisions.
The seeded single-proposer cases also require progress when the proposer
survives. The crash snapshot in `test_crashes.py` explicitly checks two
acceptances before any learner reports a decision. If message counts change,
check that this snapshot still describes the intended failure window.

The two retry cases in `test_liveness.py` compare progress after a crash.
The automatic case assumes the surviving proposer can finish without another
local request or an external timer. The explicit case supplies another local
request. A failure of the automatic case identifies a dependency on retry
policy. It does not establish disagreement. The conflicting-notification unit
tests inject inconsistent inputs directly to check defensive behavior. A
failure there alone does not show that a valid schedule produces those inputs.

Full branch coverage and bounded runs cannot prove safety or termination.
MPI smoke tests measure communication separately.

## Test one Paxos method at a time

Each file in [tests/unit](tests/unit) targets one method. Run from the
repository root. No MPI launcher or completed event loop is needed.

```sh
uv run pytest -v tests/unit/test_init.py
uv run pytest -v tests/unit/test_propose.py
uv run pytest -v tests/unit/test_on_recieve.py
uv run pytest -v tests/unit/test_receive_prepare.py
uv run pytest -v tests/unit/test_receive_promise.py
uv run pytest -v tests/unit/test_receive_accept.py
uv run pytest -v tests/unit/test_receive_accepted.py
uv run pytest -v tests/unit/test_receive_decide.py
uv run pytest -v tests/unit/test_receive_reject.py
```

Use `uv run pytest -v tests/unit` to run all method tests. A method that
still raises `NotImplementedError` will fail its own cases. The routing tests
replace all six handlers with mocks. The handler tests bypass the router.
[Fixtures](tests/unit/conftest.py) supply fresh nodes and a pending proposal
without calling `propose()`. Use [the simulator tests](tests/test_paxos.py)
later to check that the methods work together.

### Provisional handler contracts

These examples describe the current project choices.
Revise the tests if the team chooses a different wire format or retry policy.
[Message examples](tests/unit/messages.py) use dictionaries with `type` and
`ballot`. A ballot is a `Ballot(counter, rank)` named tuple from `paxos.protocol`.
The counter is compared first, with rank breaking ties.
The sender rank is passed separately. Silence is `[]`.

| Message | Additional fields used in examples | Delivery |
| --- | --- | --- |
| PREPARE | The current proposal includes `value` | Broadcast |
| PROMISE | `accepted_ballot` and `accepted_value`, initially `Ballot(-1, -1)` and `None` | Reply to proposer |
| ACCEPT | `value` | Broadcast |
| ACCEPTED | `value` | Reply to proposer |
| DECIDE | `value` | Broadcast |
| REJECT | `promised_ballot` alongside the rejected `ballot` | Reply to proposer |

The REJECT test allows a deferred retry or an immediate new PREPARE.
The duplicate delivery cases check repeated inputs to a handler in isolation.
They do not simulate additional process crashes.

## Benchmark MPI message complexity

Run [benchmark.py](benchmark.py) once from the project root. It starts a fresh
MPI job per trial with the current Python interpreter. The launcher requires
`mpiexec` on PATH. Use `uv run python benchmark.py --help` for all options.

```sh
# Baseline, contention, and crash-stop trials
uv run python benchmark.py --processes 5 --proposers 1 --verbose
uv run python benchmark.py -n 5 -p 3 --trials 10 --seed 42 --output results/runs.csv
uv run python benchmark.py -n 7 -p 3 -f 2 --fail-min 1 --fail-max 3 --timeout 15 --seed 42
# Intentionally lose the majority
uv run python benchmark.py -n 5 -p 2 -f 3 --allow-over-quorum --fail-max 1 --seed 42
```

To collect a process-count sweep, append results to the same CSV.

```sh
for n in 3 5 7 9 11; do
    uv run python benchmark.py -n "$n" -p 1 --trials 5 --seed 42 --output results/baseline.csv
done
```

### What the numbers mean

- `network_messages` counts initiated Paxos sends between ranks, even on one
  computer or when the receiver has failed. A broadcast adds N − 1 remote
  sends and one local copy. `logical_messages` includes both. The six
  message-type columns count remote sends only. MPI control traffic is excluded.
- With one proposer and no failures, expect 5(N − 1) remote sends and 5N
  logical messages after all replies have arrived. Each additional PREPARE
  broadcast by a proposer counts as a retry.
- The seed determines proposer ranks, crash schedules, and per-rank backoff
  random streams. It increases by one per trial. MPI delivery order can vary.
  Proposers submit distinct values such as `proposal_2` before delivery starts.
- Any rank, including a proposer, may fail after processing a randomly selected
  number of messages (default 1–2, inclusive). The triggering handler completes
  first. Crashed ranks stop participating in Paxos and discard further messages
  but remain alive for MPI accounting. No replacement proposers are started.
  The console shows actual/requested failures. Check `failure_schedule` and
  `failed_ranks` in verbose or CSV output if a trigger was never reached.
- `SUCCESS` requires at least one survivor and the same proposed value learned
  by all survivors. Decisions observed before crashes also count for agreement.
  Other outcomes include `PARTIAL`, `NO_SURVIVORS`, `DISAGREEMENT`,
  `INVALID_VALUE`, `STALLED` (traffic exhausted), and `TIMEOUT`.
- The worker periodically pauses for a global count of sent messages minus
  processed and discarded messages. At zero balance it also checks for
  suspended handlers. The trial can finish when none remain or every
  survivor has decided. Failure and cutoff cancel suspended tasks. This measurement
  assumes every MPI rank participates in bookkeeping. It is separate from
  the team's general distributed termination design.
- `decision_ms` measures the last surviving learner's first decision relative
  to the synchronized start. `elapsed_ms` includes sampling overhead through
  the last checkpoint. Both exclude MPI startup. Sampling every roughly 5 ms
  can affect scheduling. The default 10-second cutoff is checked between
  steps. MPI synchronization can delay the final snapshot. `timed_out` flags a cutoff
  even if the survivors agreed while traffic was outstanding.
- Repeated runs report a success rate across all trials. Message statistics
  use completed successes only, with population standard deviation and
  nearest-rank p95. Keep timeout rows for analysis because their message
  counts can be incomplete. Launcher errors exit with a diagnostic.

Run `uv run pytest -q tests/test_benchmark.py` to check accounting and real MPI
launches. The benchmark tests require an MPI launcher with three available ranks.
