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

Full details, flow chart, recovery table and limitations: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Run modes

| Mode | When | What is rebuilt |
|---|---|---|
| `bootstrap` | No checkpoint yet | All source partitions |
| `incremental` | Only appends / compaction since the checkpoint | Partitions that received rows |
| `mutation` | Updates, deletes or overwrites since the checkpoint | All partitions (correct, not incremental) |
| `fallback` | Checkpoint snapshot expired or untraceable | All partitions |
| `noop` | Nothing new since the checkpoint | Nothing |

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

> **Windows users:** use **WSL2** (Ubuntu). Native Windows needs extra Hadoop binaries and often hits
> file-permission errors with Spark.

```bash
git clone https://github.com/yuvraj182005/late-data-incremental-processing.git
cd late-data-incremental-processing
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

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

Both runs: 3 repeats, fixed seed (rows and partitions are identical across repeats; only timings vary),
local Spark `local[*]` on one machine (Python 3.10.12, PySpark 3.5.1, Java 17.0.21.1, 12 CPUs, WSL2).
Full tables with partition counts, mean times and the saved JSON/CSV are in
[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

**Dense lateness**: `--days 20 --events 5000 --late-rate 0.05 --max-delay 10 --skew 4` (104,342 rows, 20 partitions)

| Strategy | Covers max delay | Rows scanned | Reduction vs full | Median time (s) | Incorrect partitions | Events missed |
|---|---|---|---|---|---|---|
| Full refresh | n/a | 1,090,696 | 0% | 22.8 | 0 | 0 |
| 3-day lookback | no | 290,666 | 73.4% | 13.1 | **17** | **1,218** |
| 11-day lookback | yes | 854,277 | 21.7% | 18.0 | 0 | 0 |
| Snapshot-driven (this repo) | n/a | 854,277 | 21.7% | 29.9 | 0 | 0 |

**Sparse long-tail lateness**: `--days 45 --events 20000 --late-rate 0.002 --max-delay 30 --skew 8` (901,652 rows, 45 partitions)

| Strategy | Covers max delay | Rows scanned | Reduction vs full | Median time (s) | Incorrect partitions | Events missed |
|---|---|---|---|---|---|---|
| Full refresh | n/a | 20,735,683 | 0% | 112.7 | 0 | 0 |
| 3-day lookback | no | 2,642,383 | 87.3% | 43.1 | **42** | **400** |
| 31-day lookback | yes | 18,631,364 | 10.1% | 92.9 | 0 | 0 |
| Snapshot-driven (this repo) | n/a | 8,172,217 | **60.6%** | 98.3 | 0 | 0 |

**What these results support**

- **Correctness without knowing the maximum delay.** The snapshot-driven pipeline matched the ground truth in
  both runs. A short lookback did not: 17 partitions and 1,218 events wrong in the dense run, 42 partitions and
  400 events wrong in the sparse run. Short lookbacks look cheapest only because they skip data.
- **Cost depends on how lateness is spread.** Against a lookback that is long enough to be correct, the pipeline
  scanned the **same** rows in the dense run (late data touched most recent partitions on most days) and
  **56% fewer rows** in the sparse run (8.2M vs 18.6M). The pipeline's advantage is largest when a safe lookback
  must be long but few partitions actually change.
- **The benchmark favors the lookback.** The correct lookbacks were sized with advance knowledge of the maximum
  delay (11 and 31 days). In practice that value is unknown, and a wrong guess silently loses data.
- **No wall-clock speedup at this scale.** Snapshot-driven was slower than the correct lookback in the dense run
  (29.9 s vs 18.0 s) and about 6% slower in the sparse run (98.3 s vs 92.9 s), though faster than full refresh in
  the sparse run (98.3 s vs 112.7 s). Each run pays for snapshot-metadata queries, the audit and the checkpoint
  update, and this is a single local machine, so Spark overhead dominates. These runs were not profiled, so the
  cause is a hypothesis, not a finding. **Read rows scanned and correctness, not runtime.**
- **Partition granularity costs read amplification.** A handful of late rows forces a rebuild of their whole
  partition (about 9 partitions per day in the sparse run, even with a 0.2% late rate). Finer partitions
  (for example hourly) would reduce this and are not benchmarked here.

## Limitations (read before relying on it)

- **Per-partition stateless transformations only.** Running totals, cross-day windows and sessionization are
  not supported and would silently go stale for later days. See the transformation model in
  [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#7-supported-transformation-model).
- **Updates and deletes are correct but not incremental:** they trigger a rebuild of all partitions.
- **Single writer.** Concurrent runs are detected at the checkpoint but not prevented; schedule with
  `max_active_runs=1` or equivalent.
- Assumes linear snapshot history and identical duplicate deliveries.
- Synthetic data on a single machine, 3 repeats. Runtime numbers reflect Spark overhead more than large-scale
  behavior, and the pipeline showed no wall-clock speedup in these runs.
- Whole-partition rebuilds mean a few late rows can cost a full partition read.
- The Airflow DAG is provided as an example and has not been run in CI.

## Project layout

```
src/
  common.py            Spark + Iceberg session, logging, table DDL
  snapshots.py         pure snapshot-history logic (unit-tested without Spark)
  pipeline.py          detect → process → audit → publish → commit, errors, logging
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

## Roadmap

- [x] Generate and record benchmark results (dense and sparse)
- [ ] Profile and reduce per-run overhead (metadata queries, audit passes, checkpoint merge)
- [ ] Benchmark finer partitioning (hourly) and larger tables
- [ ] Incremental handling of updates/deletes via manifest diffing or Iceberg changelog views
- [ ] Expanding the rebuild set for stateful (cross-partition) transformations
- [ ] Iceberg branch-based Write-Audit-Publish
- [ ] Per-run metrics table and capped backlog processing after long outages

## License

MIT
