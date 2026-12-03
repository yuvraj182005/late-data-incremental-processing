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

Generate them with the commands above and paste the `.md` tables here. Keep the config and environment
lines with the table so a result can be reproduced.

### Dense lateness
_Not yet generated with the final benchmark script._

### Sparse long-tail lateness
_Not yet generated with the final benchmark script._

## Earlier single-run results (superseded)

These came from an earlier version of the benchmark (one repeat, 3-day lookback only, no repeat statistics,
before the audit was reduced to single-pass aggregations). They are kept for transparency only, and they
do not use the fair lookback baseline.

`--days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4 --lookback 3`

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | 210 | 1,090,696 | 18.5 | 0 |
| 3-day lookback | 60 | 290,666 | 12.5 | 17 |
| Snapshot-driven | 165 | 854,277 | 39.3 | 0 |

`--days 10 --events 5000 --late-rate 0.05 --max-delay 10 --skew 1 --lookback 3`

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | 55 | 279,173 | 7.2 | 0 |
| 3-day lookback | 30 | 135,637 | 5.3 | 7 |
| Snapshot-driven | 55 | 279,173 | 22.3 | 0 |

Note: an earlier suggestion to use `--lookback 10` for `--max-delay 10` was off by one. A 10-day lookback
covers delays up to 9 days, so 11 is the smallest sufficient value.
