# Paxos backoff pilot

**Async waiting made the largest difference to completion.** Across the 43
contested workloads and six matched pairs of policies, async completed
241 of 258 trials (93.4%). Blocking completed 115 of 258 (44.6%). On the
111 pairs where both completed, the median per-pair change was **40.0% fewer
remote messages** and **76.5% lower consensus latency** with async waiting.

The pilot ran 588 fresh MPI jobs in randomized order. There were 428 successes,
seven partial decisions and 153 timeouts. No conflicting or unproposed first
decisions were observed. All 72 single-proposer controls completed with the
expected 5(N−1) remote messages. No failures were injected.

## What to try next

**B6 is the strongest candidate for repeat testing.** It uses async waiting,
exponential scaling, a 50–500 ms base delay and current active rejection
counting. It completed all 43 contested workloads. Among the five variants
that completed all 43, it had the lowest median consensus latency and lowest
mean remote sends. B8, the existing implementation, also completed all 43.
Across those same workloads, B6's median latency was 94.3 ms versus 116.1 ms
for B8. Both had a median of 5,103 remote sends. Their respective p95 counts
were 9,135 and 10,521.

Run B6 and B8 again with different seeds, alongside A3 (async random with a
50–500 ms delay) and B5 (async exponential counting all rejections). Emphasize
64 ranks with 28–38 proposers and full contention. Vary seeds within each
setting before claiming a general performance advantage. The 64 ranks shared
32 logical CPUs. Each pilot observation used seed 42.

![Outcomes by proposer count](graphs/contention_heatmap.png)

## Which changes mattered?

- **Switching to async while keeping B8's other settings fixed** (B4 → B8)
  raised completions from 21 to 43. In the 21 paired successes, median
  per-pair reductions were 45.2% in remote messages and 61.6% in latency.
- **Shorter delays were sensitive to the retry policy.** With async random
  waiting (A3 → A4), completions fell from 43 to 26. In the 26 joint
  successes the median message increase was 2,171%. With async exponential
  waiting (B6 → B8) completion stayed at 43 and the median paired changes
  were +2.6% in messages and +9.4% in latency.
- **Exponential scaling helped most with short async delays** (A4 → B8).
  Completion rose from 26 to 43. Median paired traffic fell 96.2% and latency
  fell 80.2%. With the longer base (A3 → B6) the median per-pair traffic
  change was zero, but the p95 message count fell from 101,619 to 9,135.
- **Counting only current active rejections** raised blocking exponential
  completions from 32 to 40 across 86 workloads. Async exponential already
  completed all 86 under either counting rule. Across both modes and scales
  the median paired change in traffic was zero and latency fell 1.0%.
- **Original policy to current policy** (A1 → B8) raised completions from
  20 to 43. The 20 matched successes used 42.9% fewer messages and had
  90.5% lower latency by median paired percentage change.

## Contested workloads by variant

The two median columns use each variant's completed runs only. A variant with
many timeouts can look fast because it finished easier workloads. Use the
[matched comparisons](summaries/paired_effects.csv) to control for this.

| ID | Waiting | Strategy | Base ms | Rejections | Complete / 43 | Partial | Timeouts | Median sends | Median ms |
|---|---|---|---:|---|---:|---:|---:|---:|---:|
| A1 | Blocking | Random | 50–500 | — | 20 | 0 | 23 | 6,489 | 566.8 |
| A2 | Blocking | Random | 5–50 | — | 23 | 0 | 20 | 7,119 | 92.6 |
| A3 | Async | Random | 50–500 | — | 43 | 0 | 0 | 4,725 | 118.5 |
| A4 | Async | Random | 5–50 | — | 26 | 0 | 17 | 100,548 | 374.3 |
| B1 | Blocking | Exponential | 50–500 | All | 16 | 2 | 25 | 5,292 | 1,022.7 |
| B2 | Blocking | Exponential | 50–500 | Relevant | 19 | 0 | 24 | 6,615 | 1,026.7 |
| B3 | Blocking | Exponential | 5–50 | All | 16 | 3 | 24 | 5,733 | 143.2 |
| B4 | Blocking | Exponential | 5–50 | Relevant | 21 | 2 | 20 | 6,615 | 156.1 |
| B5 | Async | Exponential | 50–500 | All | 43 | 0 | 0 | 5,103 | 141.1 |
| B6 | Async | Exponential | 50–500 | Relevant | 43 | 0 | 0 | 5,103 | 94.3 |
| B7 | Async | Exponential | 5–50 | All | 43 | 0 | 0 | 5,229 | 116.8 |
| B8 | Async | Exponential | 5–50 | Relevant | 43 | 0 | 0 | 5,103 | 116.1 |

## Data and charts

[Methods and limitations](methods.md) · [Configuration key](configurations.csv) · [Schedule](schedule.csv) · [Raw records by variant](raw/) · [All 588 rows](summaries/combined_results.csv)

| Measurement | Table | Chart |
|---|---|---|
| Completion | [Rates](summaries/success_rates.csv) | [Contested workloads](graphs/success_rate.png) |
| Traffic | [Message counts](summaries/message_complexity.csv) | [Varying proposers](graphs/message_complexity.png) · [Varying ranks](graphs/process_scalability.png) |
| Delay | [Latency](summaries/consensus_latency.csv) | [Completed runs](graphs/consensus_latency.png) |
| Backoff | [Wait statistics](summaries/backoff_statistics.csv) | [Retries](graphs/retry_frequency.png) · [Rejections](graphs/rejection_frequency.png) |
