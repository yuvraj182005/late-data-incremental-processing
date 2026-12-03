# Architecture

## 1. The problem

Records arrive after the event-date partition they belong to has already been processed
(offline devices, retries, outages, slow upstream jobs). A job that processed `2026-01-05` on
`2026-01-06` never notices a record for `2026-01-05` that lands on `2026-01-12`.

**Why a fixed lookback can miss data.** A lookback of *k* days rebuilds the current day and the
previous *k-1* days on each run. A record that is more than *k-1* days late falls outside that window
and is never counted. Choosing *k* needs the maximum lateness in advance, and a safe *k* means
re-reading many unchanged partitions on every run.

## 2. Components

```mermaid
flowchart TB
    subgraph Storage[Iceberg tables]
        SRC[(raw_events<br/>partitioned by event_date)]
        TGT[(daily_metrics<br/>partitioned by event_date)]
        ST[(pipeline_state<br/>last_snapshot_id)]
    end
    subgraph Pipeline[src/pipeline.py]
        D[detect_affected]
        P[process_dates + transform]
        A[audit]
        PUB[publish]
        C[commit_checkpoint]
    end
    SRC -- snapshots + incremental read --> D
    ST -- checkpoint --> D
    D --> P
    SRC -- full affected partitions --> P
    P --> A --> PUB --> TGT
    PUB --> C --> ST
```

| Component | Code | Role |
|---|---|---|
| Source table | `raw_events` | Iceberg, partitioned by `event_date` |
| State table | `pipeline_state` | Last processed source `snapshot_id` per pipeline |
| Detector | `detect_affected`, `snapshots.py` | Decides which partitions to rebuild and in which mode |
| Processor | `process_dates`, `transform` | Recomputes complete partitions from the source |
| Auditor | `audit` | Data-quality gate before anything is published |
| Publisher | `publish` | Atomic partition overwrite, plus deletion of partitions with no rows left |
| Committer | `commit_checkpoint` | Advances the checkpoint last, with an optimistic check |

## 3. Execution flow

```mermaid
flowchart TD
    S([run starts]) --> H{source has snapshots<br/>and head != checkpoint?}
    H -- no --> NOOP([noop])
    H -- yes --> CP{checkpoint exists?}
    CP -- no --> BOOT[mode = bootstrap<br/>all source partitions]
    CP -- yes --> W{can history be traced<br/>from head back to checkpoint?}
    W -- no, expired --> FB[mode = fallback<br/>rebuild everything]
    W -- yes --> M{any update / delete /<br/>overwrite since checkpoint?}
    M -- yes --> MUT[mode = mutation<br/>rebuild everything]
    M -- no --> INC[mode = incremental<br/>partitions that received rows]
    BOOT --> PR
    FB --> PR
    MUT --> PR
    INC --> PR[process: read FULL partitions, dedupe, aggregate]
    PR --> AU{audit passes?}
    AU -- no --> FAIL([fail: output and checkpoint untouched])
    AU -- yes --> PB[publish: overwritePartitions<br/>+ delete empty partitions]
    PB --> CM[commit checkpoint if still unchanged]
    CM --> DONE([done])
```

## 4. How change detection works

Every write to an Iceberg table creates an immutable **snapshot** with an id, a parent and an
`operation` (`append`, `replace`, `overwrite`, `delete`).

1. Read the stored checkpoint (the last source snapshot that was fully processed).
2. Read the source's `snapshots` metadata table and walk parent links from the current head back to
   the checkpoint (`walk_snapshot_chain`, unit-tested without Spark).
3. If the walk fails, the checkpoint snapshot is gone (expired), so rebuild everything.
4. If every snapshot in the chain is an `append` or a `replace` (compaction), run an Iceberg incremental
   read between the checkpoint and the head and collect the distinct `event_date` values of the arrived rows.
   Those are the affected partitions.
5. Otherwise rows may have been updated or deleted, which an append-only incremental read cannot see,
   so rebuild everything.

**Why complete partitions are rebuilt.** The output for a partition is recomputed from all of that
partition's source rows. This is correct for aggregates, distinct counts and joins, and it is idempotent:
running it twice yields the same result. Row-level patching would need tombstones and merge logic and is
easy to get subtly wrong.

## 5. Idempotency, checkpoints and recovery

The invariant: **the checkpoint moves only after the output for everything up to that snapshot is published.**

| Failure point | What is left behind | What happens on retry |
|---|---|---|
| Detect / process / audit | Nothing written, checkpoint unchanged | Same work is redone |
| Publish (before the overwrite commits) | Output unchanged, checkpoint unchanged | Same work is redone |
| Publish: overwrite done, empty-partition delete not done | Output partly updated, checkpoint unchanged | Redone; overwrite is idempotent and the delete completes |
| Publish done, **checkpoint update fails** | Output already correct, checkpoint old | Same partitions are rebuilt again to the same result; no duplicates, because partitions are overwritten, not appended |
| Checkpoint changed by another run | `CheckpointConflict` raised | Investigate: concurrent runs are unsupported |

Every failure is raised as `PipelineError` carrying the stage (`detect`, `process`, `audit`, `publish`,
`commit`) and logged as `event=failed ... stage=...`. These scenarios are covered in `tests/test_pipeline.py`.

## 6. Source mutations

| Source change | Behavior | Notes |
|---|---|---|
| Append | Incremental: only partitions that received rows are rebuilt | The main supported path |
| Compaction (`replace` snapshots) | Ignored; checkpoint advances with no rebuild | Does not change logical content |
| Update / overwrite | **Mutation mode:** rebuild all partitions | Correct but not incremental |
| Delete | **Mutation mode:** rebuild all partitions, and delete output partitions with no source rows left | Correct but not incremental |
| Expired snapshots | **Fallback mode:** rebuild all partitions | Keep snapshot retention longer than your longest outage |
| Unknown operation type | Treated as a mutation | Fails safe |

Full incremental handling of updates and deletes would need a different change-detection strategy, such as
comparing snapshot manifests/files between the checkpoint and the head to find which partitions changed, or
Iceberg's changelog view (`create_changelog_view`) on tables with row-level lineage. That is not implemented.

## 7. Supported transformation model

**Stateless per partition:** the output partition for day *D* depends only on the source rows of day *D*
(per-day counts, distinct members, per-day sums).

**Not supported:** transformations whose output depends on other partitions, such as running totals,
"first seen" flags, rolling windows that span days, or sessionization across midnight. A late record on day *D*
would change the output of later days, but only day *D* is rebuilt, so later days become silently wrong.
Supporting them requires expanding the rebuild set to the earliest affected date and every later partition that
depends on it. This is deliberately not implemented, and the project does not claim to support it.

Also assumed: duplicate deliveries are identical (retries), so de-duplicating by `event_id` is deterministic.

## 8. Concurrency model

**Supported: one pipeline instance per (source, target, state) at a time.**

Safeguards, which detect problems but do not make concurrent runs safe:
- The checkpoint is read before processing and re-checked immediately before publishing
  (`assert_checkpoint_unchanged`).
- The checkpoint update only applies if the stored value still equals the value this run started from, and
  raises `CheckpointConflict` otherwise.

Gap: two overlapping runs could both publish, and the run that read an older source snapshot could overwrite a
partition after the newer run. The guard would then fail the loser's checkpoint commit, but its stale output
would remain until the next rebuild of that partition. Prevent overlap in the scheduler instead
(for example Airflow `max_active_runs=1`, see `airflow/dags/`). Distributed locking is intentionally out of scope.

## 9. Spark execution notes

- The source partitions are scanned **once** per run: the source statistics action fills the cache, and the
  transformation reads from it.
- The audit is two single-pass aggregations (one over the source partitions, one over the cached result),
  not a series of separate `count()` jobs.
- The result is cached once and reused by the audit and by the write. `overwritePartitions()` only touches
  partitions present in the result.
- `write.spark.fanout.enabled` is set so Iceberg writes to many partitions without requiring a sort.
- No explicit repartitioning or file-size tuning is done. On large tables, run Iceberg's `rewrite_data_files`
  periodically to compact small files; the pipeline treats those compaction snapshots as no-ops.

## 10. Scheduling

`airflow/dags/incremental_pipeline_dag.py` is an optional DAG that runs one pass per schedule with retries and
`max_active_runs=1`. It is not a dependency of the project and has not been executed as part of the test suite.
