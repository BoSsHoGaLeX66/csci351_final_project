# Paxos with Python and MPI

**CSCI 351 Distributed Computing** · Professor Talmage · December 17, 2026<br>
Alex Searle, Avery Hood, and Sumit Dhar

[Final report (PDF)](report/final_report.pdf) · [LaTeX source](report/final_report.tex) · [Experiment results](results/factorial/README.md)

This project implements single-decree Paxos. Each MPI process (rank) can propose,
accept, and learn a value. We use it to study how processes agree on one value
when several propose at once, messages arrive in different orders, or processes
stop participating. A replicated state machine is future work.

## Run a live demo

Install Python 3.11 or later, [uv](https://docs.astral.sh/uv/), and an MPI
runtime such as MPICH. The launcher and the MPI library loaded by mpi4py must
match. We used MPICH 4.3.2. From the repository root, run

```sh
uv sync
mpiexec --version
uv run python benchmark.py -n 3 -p 1 --seed 42 --demo
```

The script launches MPI itself. With this seed, rank 2 submits its value.
Look for these events, shown here without the elapsed times.

```text
rank 2  PROPOSE  value=proposal_2
rank 2  DECIDED  value=proposal_2
rank 0  DECIDED  value=proposal_2
rank 1  DECIDED  value=proposal_2
```

Now try competing proposals, a simulated failure, or a message trace.

```sh
uv run python benchmark.py -n 5 -p 3 --seed 42 --demo
uv run python benchmark.py -n 5 -p 5 -f 1 --seed 42 --demo
uv run python benchmark.py -n 3 -p 1 --seed 42 --trace
```

- `--demo` shows initial proposals, retries, each rank's first decision,
  simulated failures and the trial cutoff. Times are milliseconds since each
  rank left the start barrier. MPI can display lines out of order.
- `--trace` includes the demo plus outgoing messages, destinations and ballot
  details. A broadcast appears once as `-> all`, including the local copy.
  `DECIDE` is a message. `DECIDED` shows the rank's observed decision.
- Events go to stderr. The trial summary and optional `--verbose` JSON go to
  stdout. Leave both demo flags off for timing experiments because printing
  can affect scheduling.

## Project structure

```mermaid
flowchart TD
    Launcher[benchmark.py] -->|mpiexec| Worker[benchmarks/experiment.py per rank]
    Worker --> Driver[paxos/driver.py]
    Driver <--> Protocol[paxos/protocol.py]
    Driver <--> Transport[paxos/transport.py]
    Transport <--> Peers[Other MPI ranks]
    Simulator[tests/network.py] <--> Protocol
```

| Component | Responsibility |
| --- | --- |
| [Paxos](paxos/protocol.py) | Student implementation of the protocol, including ballot ordering, message handlers and decisions. |
| [Driver](paxos/driver.py) | Runs asynchronous handlers, queues local messages and tracks MPI sends. |
| [Transport](paxos/transport.py) | Sends and receives Python objects with mpi4py. |
| [Simulator](tests/network.py) | Exercises the same protocol with controlled delivery and crashes in memory. |
| [Benchmark worker](benchmarks/experiment.py) | Runs a trial, collects [metrics](benchmarks/results.py) and optionally prints [demo events](benchmarks/demo.py). |

## Verify the project

Run the checks separately to distinguish MPI connectivity, driver communication
and single-proposer consensus. These commands use the uv environment on Linux.

```sh
uv run mpiexec -n 3 .venv/bin/python -m tests.mpi_smoke
uv run mpiexec -n 3 .venv/bin/python -m tests.mpi_driver_smoke
uv run mpiexec -n 3 .venv/bin/python -m tests.mpi_consensus_smoke
uv run pytest -q
```

The full suite launches real MPI trials. For just the protocol and simulated
network, run `uv run pytest -q tests/unit tests/test_paxos.py tests/test_network.py`.
To focus on one method, use `uv run pytest -v tests/unit/test_propose.py`.

**Known test failures.** Three defensive tests in
[test_receive_decide.py](tests/unit/test_receive_decide.py) inject a second
decision with a different Python type. Python compares `False == 0` and
`True == 1` as equal. The tests require the original type to remain unchanged.

The simulator tests assume one participant per rank, each able to propose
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
  number of messages (default 1–2, inclusive). The triggering message is processed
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

## What we observed

The [backoff pilot](results/factorial/README.md) ran 588 MPI jobs on one
machine. Across matched settings with competing proposers, asynchronous
waiting completed 241 of 258 trials and blocking waits completed 115 of 258.
The current asynchronous exponential policy completed all 43 contested
settings. Each setting was tried once per policy, so these counts describe the
runs we observed. See the [methods](results/factorial/methods.md) for delay
ranges, hardware, and limitations.

[![Completion by retry policy](report/figures/completion.png)](results/factorial/README.md)

In the [32-rank failure sweep](results/32_ranks_failures.csv), all 32 ranks
proposed. The runs with 1 through 15 simulated failures reached consensus.
With 16 failures, only 16 ranks remained and the run timed out. A majority of
the original 32 requires 17 ranks.

[Failure graph](results/32_ranks_failures.png) · [Retry strategy comparison](results/async_comparison.png)

## Rebuild the report

The report combines the [Word draft](Final%20Project%20Report%20.docx) and
[original proofs](paxos_proofs.tex). Its [appendix](report/proofs.tex),
[figures](report/figures) and [bibliography](report/references.bib) are
self-contained. With pdfLaTeX, BibTeX and the LaTeX packages listed in the
preamble installed, run

```sh
cd report
pdflatex final_report.tex
bibtex final_report
pdflatex final_report.tex
pdflatex final_report.tex
```

For background, see Leslie Lamport's [The Part-Time Parliament](https://lamport.azurewebsites.net/pubs/lamport-paxos.pdf)
and [Paxos Made Simple](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf).
