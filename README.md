# Late-Data Incremental Processing

Incremental ETL for **late-arriving data** using **Apache Iceberg snapshots** and PySpark.
Instead of reprocessing a fixed lookback window or running manual backfills, the pipeline
asks Iceberg *which event-date partitions actually received new data*, rebuilds only those,
validates the result, and publishes it atomically.

> Inspired by Netflix's [Psyberg](https://netflixtechblog.com/1-streamlining-membership-data-engineering-at-netflix-with-psyberg-f68830617dd1).
> This is an independent, simplified implementation for learning and experimentation, not Netflix code.

## The problem

Events arrive late (offline devices, retries, outages, slow upstream jobs). A job that already
processed `2026-01-05` will never notice records for that day that show up on `2026-01-09`.

| Approach | Weakness |
|---|---|
| Fixed lookback window | Recomputes unchanged data every run, and still misses data older than the window |
| Manual backfill | Needs a human to notice, error-prone, slow |
| Row-level CDC / MERGE | Complex, hard to get right for aggregates and joins |

## How it works

```mermaid
flowchart LR
    A[(Iceberg source<br/>partitioned by event_date)] --> B[1. Detect<br/>snapshots since checkpoint<br/>→ affected partitions]
    B --> C[2. Process<br/>read FULL affected partitions<br/>dedupe + aggregate]
    C --> D[3. Audit<br/>row counts, nulls, duplicates]
    D --> E[4. Publish<br/>atomic partition overwrite]
    E --> F[5. Commit<br/>advance snapshot checkpoint]
    F -. state table .-> B
```

1. **Detect**: read the source incrementally between the last processed snapshot and the current one; collect the distinct `event_date` values of the rows that arrived.
2. **Process**: recompute those partitions in full from the source (correct for aggregates, distinct counts and joins).
3. **Audit**: fail the run before publishing if the output looks wrong.
4. **Publish**: `overwritePartitions()` replaces only the affected output partitions in one atomic Iceberg commit.
5. **Commit**: move the checkpoint forward only after publish succeeds. A failed run is simply retried from the same checkpoint.

Why whole partitions? Rebuilding a partition from complete input is **idempotent** and always correct, and it is
cheaper than a lookback window because only changed partitions are touched.

## Features

- Detects late data of **any** age, with no lookback guess
- Idempotent and retry-safe (partition overwrite + late checkpoint)
- Audit gate before publishing (Write-Audit-Publish style)
- Bootstrap mode for the first run
- Fallback to a full rebuild if the checkpoint snapshot has expired
- Benchmark that measures cost **and correctness** against a ground-truth recompute

## Quick start

Requires **Python 3.10+** and **Java 11 or 17** (Spark 3.5 does not support newer Java such as 25).

> **Windows users:** run this inside **WSL2** (Ubuntu). Native Windows needs extra Hadoop binaries
> and often hits file-permission errors with Spark.

```bash
git clone https://github.com/yuvraj182005/late-data-incremental-processing.git
cd late-data-incremental-processing
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m src.demo                      # 6 simulated days with late arrivals (resets its tables each run)
python -m pytest -q                     # 4 tests
python -m benchmarks.run_benchmark --days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4
```

The first run downloads the Iceberg Spark runtime jar automatically. `make install`, `make demo`,
`make test` and `make benchmark` are shortcuts for the same commands.

## Project layout

```
src/
  common.py            Spark + Iceberg session, table DDL
  generate_events.py   synthetic events with configurable late arrivals and skew
  pipeline.py          detect → process → audit → publish → commit
  baselines.py         full-refresh and lookback strategies for comparison
  demo.py              end-to-end demo
benchmarks/
  run_benchmark.py     cost + correctness comparison
tests/
  test_pipeline.py     correctness, idempotency, very-late-data tests
docs/
  ARCHITECTURE.md      design notes and edge cases
```

## Benchmark results

All runs use synthetic data on a local Spark session (WSL2, single machine). Every strategy writes
to its own output table, and **"Incorrect partitions"** counts output partitions that differ from a
ground-truth full recompute of the source at the end of the run.

`--skew` controls how late data is distributed: `1` is uniform over `1..max-delay` days, higher values
make most late events about one day late with a long tail.

### Run 1: dense lateness, 3-day lookback

`--days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4 --lookback 3`

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | 210 | 1,090,696 | 18.5 | 0 |
| 3-day lookback | 60 | 290,666 | 12.5 | **17** |
| Snapshot-driven (this repo) | 165 | 854,277 | 39.3 | **0** |

### Run 2: smaller, uniform lateness

`--days 10 --events 5000 --late-rate 0.05 --max-delay 10 --skew 1 --lookback 3`

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | 55 | 279,173 | 7.2 | 0 |
| 3-day lookback | 30 | 135,637 | 5.3 | **7** |
| Snapshot-driven (this repo) | 55 | 279,173 | 22.3 | **0** |

### What these results show

- **Correctness is the clear win.** The snapshot-driven pipeline matched the ground truth in every run.
  The 3-day lookback left 17 and 7 partitions wrong because late data arrived after its window.
- **The lookback is cheap only because it is wrong.** A lookback long enough to be correct must cover the
  maximum delay, which is rarely known in advance. Run 3 below tests that fairer baseline.
- **Cost savings are modest when lateness is dense.** In Run 1 the pipeline rebuilt about 21% fewer partitions
  and scanned about 22% fewer rows than full refresh. In Run 2, with uniform lateness over a short history,
  almost every earlier partition was touched on every run, so it rebuilt the same 55 partitions as full refresh.
  Partition-level reprocessing can only skip partitions that lateness leaves untouched.
- **Wall-clock time is worse at this scale.** With a few thousand rows per day, Spark's fixed overhead dominates,
  and the pipeline adds snapshot queries, audit passes and a checkpoint merge. Rows scanned is the metric that
  grows with table size; runtime at this scale says little about large tables.

### Run 3: correct lookback baseline (to be added)

A lookback that covers the maximum delay is the fair comparison for Run 1's data.

```bash
python -m benchmarks.run_benchmark --days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4 --lookback 10
```

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | _fill in_ | _fill in_ | _fill in_ | _fill in_ |
| 10-day lookback | _fill in_ | _fill in_ | _fill in_ | _fill in_ |
| Snapshot-driven (this repo) | _fill in_ | _fill in_ | _fill in_ | _fill in_ |

### Run 4: sparse, long-tail lateness (to be added)

Closer to production: little data arrives late, and nobody knows how late it can be, so a safe lookback must be long.

```bash
python -m benchmarks.run_benchmark --days 45 --events 20000 --late-rate 0.002 --max-delay 30 --skew 8 --lookback 30
```

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | _fill in_ | _fill in_ | _fill in_ | _fill in_ |
| 30-day lookback | _fill in_ | _fill in_ | _fill in_ | _fill in_ |
| Snapshot-driven (this repo) | _fill in_ | _fill in_ | _fill in_ | _fill in_ |

Runs 3 and 4 have not been run yet. Replace the placeholders with the output of `benchmarks/results.md`,
and adjust the conclusions above to match what the numbers show.

## Known limitations

- Incremental reads in Iceberg cover **append** snapshots only. Source overwrites or deletes need a different change-detection path.
- Assumes linear snapshot history and a single writer per pipeline.
- Stateful transformations (running totals, sessionization across days) need the affected set expanded to later dependent partitions.
- Benchmarks are synthetic and local. The runtime numbers reflect Spark startup and per-run overhead more than large-scale behavior.
- The audit step makes several separate Spark passes; combining them into one aggregation would reduce overhead.

## Roadmap

- [ ] Run and record benchmarks 3 and 4
- [ ] Single-pass audit to reduce per-run overhead
- [ ] Iceberg branch-based Write-Audit-Publish
- [ ] Per-run metrics table (partitions, rows, duration)
- [ ] Capped backlog processing after long outages
- [ ] Downstream propagation of affected partitions
- [ ] Stateful pipeline example
- [ ] Airflow DAG example

## License

MIT
