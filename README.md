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
still far cheaper than a lookback window because only changed partitions are touched.

## Features

- Detects late data of **any** age, with no lookback guess
- Idempotent and retry-safe (partition overwrite + late checkpoint)
- Audit gate before publishing (Write-Audit-Publish style)
- Bootstrap mode for the first run
- Fallback to a full rebuild if the checkpoint snapshot has expired
- Benchmark that measures cost **and correctness** against a ground-truth recompute

## Quick start

Requires **Python 3.10+** and **Java 11 or 17** (for Spark).

```bash
git clone https://github.com/yuvraj182005/late-data-incremental-processing.git
cd late-data-incremental-processing
python -m venv .venv && source .venv/bin/activate
make install
make demo        # 6 simulated days with late arrivals
make test        # pytest suite
make benchmark   # compares full refresh vs lookback vs snapshot-driven
```

The first run downloads the Iceberg Spark runtime jar automatically.

## Project layout

```
src/
  common.py            Spark + Iceberg session, table DDL
  generate_events.py   synthetic events with configurable late arrivals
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

Run `make benchmark` and paste the table from `benchmarks/results.md` here.

| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |
|---|---|---|---|---|
| Full refresh | _fill in_ | _fill in_ | _fill in_ | 0 |
| 3-day lookback | _fill in_ | _fill in_ | _fill in_ | _fill in_ |
| Snapshot-driven (this repo) | _fill in_ | _fill in_ | _fill in_ | 0 |

The expected pattern: the lookback strategy leaves **incorrect partitions** whenever data arrives later than
its window, while the snapshot-driven pipeline matches the full refresh at a fraction of the rows scanned.

## Known limitations

- Incremental reads in Iceberg cover **append** snapshots only. Source overwrites or deletes need a different change-detection path.
- Assumes linear snapshot history and a single writer per pipeline.
- Stateful transformations (running totals, sessionization across days) need the affected set expanded to later dependent partitions.
- Demo scale only; production use needs orchestration, monitoring and snapshot-retention policy.

## Roadmap

- [ ] Iceberg branch-based Write-Audit-Publish
- [ ] Per-run metrics table (partitions, rows, duration)
- [ ] Capped backlog processing after long outages
- [ ] Downstream propagation of affected partitions
- [ ] Stateful pipeline example
- [ ] Airflow DAG example

## License

MIT
