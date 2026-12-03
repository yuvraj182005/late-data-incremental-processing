# Benchmark methodology

## What is compared

| Strategy | Behavior |
|---|---|
| Full refresh | Rebuild every partition on every run. Always correct, cost grows with history |
| *k*-day lookback | Rebuild the current day and the previous *k-1* days on every run |
| Snapshot-driven (this repo) | Rebuild only partitions that received rows since the last checkpoint |

A lookback only covers lateness up to *k-1* days, so it is correct for this data **only if
k >= max-delay + 1**. Each benchmark therefore runs one deliberately too-short lookback (to show missed
data) and one sufficient lookback (the fair cost baseline).

## Procedure

1. A synthetic generator emits one batch per simulated day. Each batch holds that day's events plus a
   configurable share of late events for earlier days (`--late-rate`, `--max-delay`, `--skew`). Data is
   deterministic for a given `--seed`.
2. Every strategy runs after every batch, each writing to its own output table.
3. After the last day, each output is compared with a ground-truth recompute of the whole source.
4. The whole experiment is repeated `--repeats` times (fresh tables, same data); timings are reported as
   median and mean. The first repeat includes JVM and Iceberg warm-up, so use at least 3 repeats.

## Metrics

| Metric | Definition |
|---|---|
| Partitions scanned | Event-date partitions read, summed over all runs |
| Partitions rebuilt | Output partitions actually written, summed over all runs |
| Rows scanned | Source rows read, summed over all runs |
| Scan reduction vs full | `1 - rows_scanned / full_refresh_rows_scanned` |
| Median / mean time | Pipeline time summed over all days, per repeat (data generation excluded) |
| Incorrect partitions | Output partitions that differ from ground truth at the end |
| Events missed | Events in the ground truth that are absent from the strategy's output |

Timing caveat: only the snapshot-driven pipeline performs an audit and checkpoint management; the baselines
do neither. At small scale, fixed Spark overhead dominates wall-clock time, so **rows scanned and
correctness are the meaningful metrics here, not runtime.**

## How to run

```bash
make benchmark-dense      # dense lateness; 3-day (too short) and 11-day (sufficient) lookbacks
make benchmark-sparse     # sparse long-tail lateness; 3-day and 31-day lookbacks
```

Each run writes `benchmarks/results/<tag>.json` (full detail: config, environment, dataset, per-repeat
results), `<tag>.csv` (summary) and `<tag>.md` (table). Expect several minutes per run.

## Results

Environment (both runs): Python 3.10.12, PySpark 3.5.1, Java 17.0.21.1, Iceberg runtime
`iceberg-spark-runtime-3.5_2.12:1.5.2`, Spark `local[*]`, 12 CPUs, Linux (WSL2). 3 repeats, seed 7.
Raw output: `benchmarks/results/dense.{json,csv,md,log}` and `sparse.{json,csv,md,log}`.

Note on "partitions scanned": a lookback counts calendar days in its window, including days before any data
exists, so it can exceed the number of real partitions (and exceed full refresh). Rows scanned is the cleaner
cost metric.

### Dense lateness

`--days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4 --lookbacks 3,11 --repeats 3`
Dataset: 104,342 source rows in 20 partitions.

| Strategy | Covers max delay | Partitions scanned | Partitions rebuilt | Rows scanned | Scan reduction vs full | Median time (s) | Mean time (s) | Incorrect partitions | Events missed |
|---|---|---|---|---|---|---|---|---|---|
| Full refresh | n/a | 210 | 210 | 1,090,696 | 0.0% | 22.8 | 22.8 | 0 | 0 |
| 3-day lookback | no | 60 | 57 | 290,666 | 73.4% | 13.1 | 13.8 | 17 | 1,218 |
| 11-day lookback | yes | 220 | 165 | 854,277 | 21.7% | 18.0 | 18.3 | 0 | 0 |
| Snapshot-driven (this repo) | n/a | 165 | 165 | 854,277 | 21.7% | 29.9 | 33.0 | 0 | 0 |

### Sparse long-tail lateness

`--days 45 --events 20000 --late-rate 0.002 --max-delay 30 --skew 8 --lookbacks 3,31 --repeats 3`
Dataset: 901,652 source rows in 45 partitions.

| Strategy | Covers max delay | Partitions scanned | Partitions rebuilt | Rows scanned | Scan reduction vs full | Median time (s) | Mean time (s) | Incorrect partitions | Events missed |
|---|---|---|---|---|---|---|---|---|---|
| Full refresh | n/a | 1035 | 1035 | 20,735,683 | 0.0% | 112.7 | 110.5 | 0 | 0 |
| 3-day lookback | no | 135 | 132 | 2,642,383 | 87.3% | 43.1 | 52.7 | 42 | 400 |
| 31-day lookback | yes | 1395 | 930 | 18,631,364 | 10.1% | 92.9 | 92.5 | 0 | 0 |
| Snapshot-driven (this repo) | n/a | 408 | 408 | 8,172,217 | 60.6% | 98.3 | 100.1 | 0 | 0 |

### Interpretation

1. **Correctness.** The snapshot-driven pipeline produced output identical to the ground truth in both runs.
   The too-short lookback left wrong partitions and missed events in both.
2. **Rows scanned vs a correct lookback.** Equal in the dense run (854,277 each). In the sparse run the
   pipeline read 8,172,217 rows against 18,631,364, which is 56.1% fewer, and 60.6% fewer than full refresh.
3. **Why the dense run shows no saving.** With 5% late data spread over 10 days, almost every recent partition
   receives rows on most days, so there is little unchanged data to skip.
4. **Why the sparse run saves only about 56%.** Even at a 0.2% late rate, late rows land in roughly 9 different
   partitions per day, and each is rebuilt in full (read amplification from whole-partition rebuilds).
5. **Runtime.** Snapshot-driven was slower than the correct lookback in both runs (dense 29.9 s vs 18.0 s,
   sparse 98.3 s vs 92.9 s median) and faster than full refresh only in the sparse run (98.3 s vs 112.7 s).
   Per-run overhead (snapshot metadata queries, audit, checkpoint merge) plus single-machine Spark startup costs
   likely explain this, but it has not been profiled. No speedup is claimed.

### Caveats

- The correct lookbacks were given the maximum delay in advance. Unknown in practice, and an underestimate
  silently loses data (see the 3-day rows).
- Synthetic data, one machine, 3 repeats. Median and mean differ by up to ~10 s (sparse 3-day lookback), so
  small timing gaps are within noise. The first repeat includes JVM and Iceberg warm-up.
- Only the snapshot-driven pipeline audits and checkpoints; the baselines do neither, which favors them on time.
- Partitioning is daily. Finer or coarser partitioning was not tested.
