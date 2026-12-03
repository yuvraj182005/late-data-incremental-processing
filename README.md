# Late-Data Incremental Processing

Incremental ETL for **late-arriving data** with **Apache Iceberg snapshots** and PySpark.
Instead of reprocessing a fixed lookback window or running manual backfills, the pipeline asks
Iceberg *which event-date partitions actually received new rows*, rebuilds only those from complete
partitions, audits the result, publishes it idempotently, and only then advances its checkpoint.

> Inspired by Netflix's [Psyberg](https://netflixtechblog.com/1-streamlining-membership-data-engineering-at-netflix-with-psyberg-f68830617dd1).
> This is an independent, simplified implementation for learning and experimentation, not Netflix code.

## The problem

Events arrive late (offline devices, retries, outages, slow upstream jobs). A job that already
processed `2026-01-05` will not notice a record for that day that lands on `2026-01-12`.

| Approach | Weakness |
|---|---|
| Fixed *k*-day lookback | Re-reads unchanged partitions every run, and silently misses anything later than *k-1* days |
| Manual backfill | Needs a human to notice, error-prone, slow |
| Row-level CDC / MERGE | Complex, hard to get right for aggregates and joins |

## How it works

```mermaid
flowchart LR
    A[(Iceberg source<br/>partitioned by event_date)] --> B[1. Detect<br/>snapshots since checkpoint<br/>→ affected partitions]
    B --> C[2. Process<br/>read FULL affected partitions<br/>dedupe + aggregate]
    C --> D[3. Audit<br/>counts, nulls, duplicates, malformed rows]
    D --> E[4. Publish<br/>atomic partition overwrite]
    E --> F[5. Commit<br/>advance checkpoint if unchanged]
    F -. state table .-> B
```

1. **Detect:** walk the source's snapshot history from the current head back to the checkpoint. If only
   appends (and compaction) happened, an incremental read gives the event dates of the arrived rows.
2. **Process:** recompute those partitions from all of their source rows (idempotent and correct for aggregates).
3. **Audit:** one pass over the source and one over the result; fail before publishing if anything looks wrong.
4. **Publish:** `overwritePartitions()` replaces only the affected output partitions.
5. **Commit:** move the checkpoint only after publish succeeds, so any failed run can be retried.

<<<<<<< HEAD
Why whole partitions? Rebuilding a partition from complete input is **idempotent** and always correct, and it is
cheaper than a lookback window because only changed partitions are touched.
=======
Full details, flow chart, recovery table and limitations: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Run modes

| Mode | When | What is rebuilt |
|---|---|---|
| `bootstrap` | No checkpoint yet | All source partitions |
| `incremental` | Only appends / compaction since the checkpoint | Partitions that received rows |
| `mutation` | Updates, deletes or overwrites since the checkpoint | All partitions (correct, not incremental) |
| `fallback` | Checkpoint snapshot expired or untraceable | All partitions |
| `noop` | Nothing new since the checkpoint | Nothing |
>>>>>>> b3b857b (Add skew option, demo reset, benchmark results)

## Features

- Detects late data of **any** age with no lookback guess
- Idempotent, retry-safe publishing; checkpoint advances only after publish (failure points tested)
- Audit gate before publishing, including malformed-source detection
- Handles source updates/deletes and expired snapshots safely by rebuilding, instead of silently going stale
- Optimistic checkpoint guard and structured `key=value` logging with stage-tagged `PipelineError`
- Benchmarks with repeats (median/mean), correctness against ground truth, and JSON/CSV/Markdown output
- Optional Airflow DAG (`airflow/dags/`), not a dependency

## Quick start

Requires **Python 3.10+** and **Java 11 or 17** (Spark 3.5 does not support newer Java such as 25).

<<<<<<< HEAD
> **Windows users:** run this inside **WSL2** (Ubuntu). Native Windows needs extra Hadoop binaries
> and often hits file-permission errors with Spark.
=======
> **Windows users:** use **WSL2** (Ubuntu). Native Windows needs extra Hadoop binaries and often hits
> file-permission errors with Spark.
>>>>>>> b3b857b (Add skew option, demo reset, benchmark results)

```bash
git clone https://github.com/yuvraj182005/late-data-incremental-processing.git
cd late-data-incremental-processing
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

<<<<<<< HEAD
python -m src.demo                      # 6 simulated days with late arrivals (resets its tables each run)
python -m pytest -q                     # 4 tests
python -m benchmarks.run_benchmark --days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4
```

The first run downloads the Iceberg Spark runtime jar automatically. `make install`, `make demo`,
`make test` and `make benchmark` are shortcuts for the same commands.
=======
make demo          # 6 simulated days with late arrivals (resets its own tables)
make test          # full test suite (needs Spark + Java)
make test-fast     # pure-Python tests only
```

The first run downloads the Iceberg Spark runtime jar automatically. Run a single pipeline pass with
`python -m src.pipeline`.

## Benchmarks

```bash
make benchmark-dense     # dense lateness: 3-day (too short) vs 11-day (sufficient) lookback
make benchmark-sparse    # sparse long-tail lateness: 3-day vs 31-day lookback
```

Each run saves `benchmarks/results/<tag>.json`, `.csv` and `.md` with the configuration, environment,
dataset size and per-strategy results (partitions scanned/rebuilt, rows scanned, median/mean time,
incorrect partitions, events missed). Methodology and metric definitions: [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

### Results

Final results from the current benchmark script have not been generated yet. After running the commands
above, paste the tables from `benchmarks/results/dense.md` and `sparse.md` here. Do not edit the numbers.

Earlier single-run results (older script, 3-day lookback only; kept in `docs/BENCHMARKS.md`) showed:

| Strategy | Incorrect partitions | Rows scanned |
|---|---|---|
| Full refresh | 0 | 1,090,696 |
| 3-day lookback | 17 | 290,666 |
| Snapshot-driven | 0 | 854,277 |

These support one claim: a short lookback leaves wrong partitions while the snapshot-driven pipeline matches
ground truth. They do **not** yet show a cost advantage over a lookback long enough to be correct. That
comparison is what the new benchmarks measure. At this small scale, wall-clock time is dominated by Spark
overhead, so rows scanned is the metric to read.

## Limitations (read before relying on it)

- **Per-partition stateless transformations only.** Running totals, cross-day windows and sessionization are
  not supported and would silently go stale for later days. See the transformation model in
  [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#7-supported-transformation-model).
- **Updates and deletes are correct but not incremental:** they trigger a rebuild of all partitions.
- **Single writer.** Concurrent runs are detected at the checkpoint but not prevented; schedule with
  `max_active_runs=1` or equivalent.
- Assumes linear snapshot history and identical duplicate deliveries.
- Synthetic data on a single machine. Runtime numbers reflect Spark overhead more than large-scale behavior.
- The Airflow DAG is provided as an example and has not been run in CI.
>>>>>>> b3b857b (Add skew option, demo reset, benchmark results)

## Project layout

```
src/
<<<<<<< HEAD
  common.py            Spark + Iceberg session, table DDL
  generate_events.py   synthetic events with configurable late arrivals and skew
  pipeline.py          detect → process → audit → publish → commit
=======
  common.py            Spark + Iceberg session, logging, table DDL
  snapshots.py         pure snapshot-history logic (unit-tested without Spark)
  pipeline.py          detect → process → audit → publish → commit, errors, logging
>>>>>>> b3b857b (Add skew option, demo reset, benchmark results)
  baselines.py         full-refresh and lookback strategies for comparison
  generate_events.py   synthetic events with configurable late arrivals and skew
  demo.py              end-to-end demo
benchmarks/
  run_benchmark.py     reproducible benchmark (repeats, correctness, JSON/CSV/MD)
  stats.py             pure aggregation/rendering helpers
  results/             generated results
tests/
  test_pipeline.py     Spark integration tests (failures, retries, mutations, expiry, audit)
  test_snapshots.py    pure tests for snapshot-chain logic
  test_bench_stats.py  pure tests for benchmark statistics
airflow/dags/          optional Airflow DAG
docs/                  ARCHITECTURE.md, BENCHMARKS.md
```

<<<<<<< HEAD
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
=======
## Roadmap

- [ ] Generate and record final benchmark results (dense and sparse)
- [ ] Incremental handling of updates/deletes via manifest diffing or Iceberg changelog views
- [ ] Expanding the rebuild set for stateful (cross-partition) transformations
>>>>>>> b3b857b (Add skew option, demo reset, benchmark results)
- [ ] Iceberg branch-based Write-Audit-Publish
- [ ] Per-run metrics table and capped backlog processing after long outages

## License

MIT
