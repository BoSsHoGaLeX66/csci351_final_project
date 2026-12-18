# MPI backoff pilot methods

## Design

The pilot used the working tree on December 16, 2026, including uncommitted
changes. The Git base was `ad293317846b74799b301d577fb730ecf2f38602`.
[The SHA-256 manifest](original.sha256) records project files and earlier
results before the pilot. The snapshot excludes Git metadata, environment,
test caches and bytecode. Experimental copies lived outside the repository.

The host exposed 32 logical CPUs on an Intel Core i9-13900HX. Experiments used
Python 3.11.7, mpi4py 4.1.2 and MPICH 4.3.2. Each trial used a fresh MPI job
on one machine, with one job running at a time. 64 ranks share 32 CPUs. A remote
message means a send between ranks even if MPI uses shared memory.

[Configurations](configurations.csv) cross blocking and async waiting with
two scales and three retry policies. A random integer from 50 through 500
divided by 1,000 or 10,000 sets a base of 50–500 ms or 5–50 ms. A1–A4 use
that base directly. B1–B8 multiply the base by two raised to the rejection
count, including the triggering rejection. The all rule counts every
rejection. The relevant rule counts only current-ballot rejections while
undecided. No exponent cap was used. This factor is meaningful only with
exponential delays, leaving 12 distinct treatments. The same async driver
and measurement code ran every treatment. Only the delay and counting
choices varied in the rejection handler. A1 and B1 therefore represent
historical policies under the common driver.

### Workloads

| Sweep | Ranks | Initial proposers | Points per variant |
| --- | --- | --- | ---: |
| control | 2, 4, 8, 16, 32, 64 | 1 | 6 |
| full | 2, 4, 8, 16, 32, 64 | All | 6 |
| fixed64 | 64 | 1, 3, …, 63, 64 | 33 |
| boundary | 64 | Every integer from 28 through 38 | 11 |

Overlapping points were run once. There are 49 unique settings, 43 with
contention. The `all` and `contested` groups in the summaries count each
setting once. Individual sweeps overlap and should not be added together.
A group of 64 ranks requires 33 votes for a majority. That number does not
imply a theoretical limit on active proposers.

[The schedule](schedule.csv) lists the randomized execution order
(shuffle seed 351). Every trial used seed 42 for rank selection and the
same rank-specific random streams as benchmark.py. Selected ranks proposed
distinct values before delivery began. MPI arrival order remained
uncontrolled. No crashes were injected. Failure testing was reserved as a
follow-up once the contention data had been analyzed.

## Measurement

- Count each remote send once, including broadcast fan-out. The six uppercase
  message columns sum to `network_messages`. Local copies add to
  `logical_messages`. MPI coordination and bookkeeping are excluded. Each
  PREPARE broadcast after a rank's first counts as a retry.
- A roughly 5 ms sampling interval, synchronization and instrumentation can
  affect timing. The monotonic clock started after a barrier and before
  proposal submission. Times exclude process launch. `first_decision_ms` and
  `decision_ms` are the minimum and maximum observed rank-local first decision
  times from the synchronized start. Only successful rows have a group
  decision time. `elapsed_ms` includes the final checkpoint before cleanup.
- The 10 s budget applies equally to each policy. Observation of a wait stops
  at the deadline without firing an early retry. Synchronization can extend
  the reported elapsed time slightly. Suspended waits are canceled at cutoff
  or when every rank has decided and message traffic has drained.
- `waits` counts started delays. `unfinished_waits` includes interrupted
  waits. `requested_ms` sums the full sampled delays, even if they would
  outlast the experiment. `actual_wait_ms` sums time in those waits through
  return or cancellation. These durations can overlap across ranks and async
  tasks, so they can far exceed wall time. `max_requested_ms` and
  `max_actual_ms` are per-wait maxima. Very large requested totals are
  approximate floating-point values.
- `rejections_seen` counts processed rejection notifications.
  `stale_rejections` records those whose ballot differed from the receiving
  process's current ballot on arrival. Messages still in flight at cutoff
  contribute to sends but may never be processed.
- SUCCESS requires all ranks to learn the same proposed value. PARTIAL means
  some ranks learned a value. TIMEOUT means no observed decision at cutoff.
  `observed_agreement` is blank when no decision was seen. These checks use
  the first value observed per rank and cannot prove protocol safety.
  Completed cost and latency require SUCCESS with no cutoff. Incomplete
  counts measure traffic during an observation window.

## Reading the tables

The combined table stores per-trial records including sweep membership and
the remote-send ratio to the uncontended cost of 5(N−1). Per-variant
statistics use arithmetic means, medians, population standard deviation
and nearest-rank p95 across workloads. They describe variation across the
chosen settings. Each point has one observation, so these are not confidence
intervals or repeated-run estimates.

[Paired effects](summaries/paired_effects.csv) compares the left and right
variant in each comparison. Completion differences use all pairs and are
reported in percentage points. The other columns restrict comparisons to
settings completed under both variants. Delta means after minus before.
Percentage changes use the median of individual paired changes and exclude
zero baselines. Each metric includes its nonzero denominator. Pooled rows
give each treatment pair and workload equal weight before restricting to
matched completions. This can reuse a trial across different questions.

| Effect | Comparison direction |
| --- | --- |
| async | Blocking to async with the remaining settings fixed |
| shorter | Divide by 1,000 to divide by 10,000 |
| relevant | All rejections to current active rejections |
| exponential | Random to exponential with relevant counting |
| combined | Historical policies A1 or B1 to B8 |

Matched latency and traffic exclude difficult settings when one policy
fails to finish. Read completion counts alongside every paired estimate.
The one-host, single-seed pilot identifies patterns for follow-up testing.
