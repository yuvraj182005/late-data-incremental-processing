"""Snapshot-driven incremental pipeline.

detect affected partitions -> process full partitions -> audit -> publish -> commit checkpoint

The checkpoint (last processed source snapshot id) moves only after publish succeeds, and
publishing overwrites whole partitions, so any failed run can simply be retried.
"""
import logging
import time
from dataclasses import dataclass

from pyspark.sql import functions as F

from .common import SRC, TARGET, STATE, ensure_state, ensure_target
from .snapshots import has_mutation, walk_snapshot_chain

log = logging.getLogger("incremental.pipeline")


# ------------------------------------------------------------------ exceptions
class AuditError(RuntimeError):
    """The computed output failed a data-quality check."""


class CheckpointConflict(RuntimeError):
    """The checkpoint changed underneath this run (another run committed)."""


class PipelineError(RuntimeError):
    """Any failure inside a run, tagged with the stage where it happened."""

    def __init__(self, stage: str, cause: BaseException):
        super().__init__(f"pipeline failed at stage '{stage}': {cause}")
        self.stage = stage
        self.cause = cause


# ----------------------------------------------------------------- checkpoints
def head_snapshot(spark, table: str) -> int | None:
    """Latest snapshot id of a table with linear history."""
    row = spark.sql(f"""
        SELECT snapshot_id FROM {table}.snapshots
        WHERE snapshot_id NOT IN (
            SELECT parent_id FROM {table}.snapshots WHERE parent_id IS NOT NULL)
        ORDER BY committed_at DESC LIMIT 1
    """).first()
    return row[0] if row else None


def get_checkpoint(spark, name: str, state: str = STATE) -> int | None:
    row = spark.table(state).filter(F.col("pipeline") == name).first()
    return row["last_snapshot_id"] if row else None


def assert_checkpoint_unchanged(spark, name: str, expected: int | None,
                                state: str = STATE) -> None:
    current = get_checkpoint(spark, name, state)
    if current != expected:
        raise CheckpointConflict(
            f"checkpoint for '{name}' changed from {expected} to {current}; "
            "another run committed while this one was in progress")


def commit_checkpoint(spark, name: str, snapshot_id: int, state: str = STATE,
                      expected: int | None = None) -> None:
    """Advance the checkpoint, but only if it still equals `expected` (optimistic check)."""
    using = (f"SELECT '{name}' AS p, CAST({snapshot_id} AS BIGINT) AS s, "
             "current_timestamp() AS ts")
    if expected is None:
        spark.sql(f"""
            MERGE INTO {state} t USING ({using}) u ON t.pipeline = u.p
            WHEN NOT MATCHED THEN INSERT (pipeline, last_snapshot_id, updated_at)
                 VALUES (u.p, u.s, u.ts)
        """)
    else:
        spark.sql(f"""
            MERGE INTO {state} t USING ({using}) u ON t.pipeline = u.p
            WHEN MATCHED AND t.last_snapshot_id = {int(expected)} THEN
                 UPDATE SET last_snapshot_id = u.s, updated_at = u.ts
        """)
    if get_checkpoint(spark, name, state) != snapshot_id:
        raise CheckpointConflict(
            f"could not advance checkpoint for '{name}' to {snapshot_id} "
            f"(expected current value {expected})")


# ------------------------------------------------------------------- detection
def all_dates(spark, table: str) -> list:
    return sorted(r[0] for r in spark.table(table).select("event_date").distinct().collect())


def rebuild_everything_dates(spark, src: str, target: str) -> list:
    """Source partitions plus any output partitions whose source rows may be gone."""
    return sorted(set(all_dates(spark, src)) | set(all_dates(spark, target)))


def detect_affected(spark, src: str, target: str, last_id: int | None, cur_id: int):
    """Return (event_dates, mode).

    bootstrap    no checkpoint yet: rebuild everything
    incremental  only appends/compaction since the checkpoint: rebuild partitions that got rows
    mutation     updates/deletes/overwrites since the checkpoint: rebuild everything
    fallback     checkpoint snapshot is no longer traceable (expired): rebuild everything
    """
    if last_id is None:
        return all_dates(spark, src), "bootstrap"

    rows = [r.asDict() for r in spark.sql(
        f"SELECT snapshot_id, parent_id, operation FROM {src}.snapshots").collect()]
    chain = walk_snapshot_chain(rows, last_id, cur_id)
    if chain is None:
        log.warning("event=snapshot_history_missing checkpoint=%s head=%s", last_id, cur_id)
        return rebuild_everything_dates(spark, src, target), "fallback"
    if has_mutation(chain):
        ops = sorted({r["operation"] for r in chain})
        log.warning("event=source_mutation operations=%s", ops)
        return rebuild_everything_dates(spark, src, target), "mutation"

    changed = (spark.read.format("iceberg")
               .option("start-snapshot-id", last_id)
               .option("end-snapshot-id", cur_id)
               .load(src)
               .select("event_date").distinct().collect())
    return sorted(r[0] for r in changed), "incremental"


# ------------------------------------------------------------------- transform
def transform(df):
    """Dedupe retried events (identical duplicates), then aggregate per day and country.

    Supported model: stateless per partition. Each output partition depends only on the
    source rows of the same event_date.
    """
    return (df.dropDuplicates(["event_id"])
              .groupBy("event_date", "country")
              .agg(F.count("*").alias("events"),
                   F.countDistinct("member_id").alias("active_members")))


@dataclass
class SourceStats:
    rows_read: int
    distinct_events: int
    null_keys: int
    dates: set


@dataclass
class ResultStats:
    rows: int
    events_sum: int
    nulls: int
    distinct_keys: int
    dates: set


def _source_stats(src_df) -> SourceStats:
    r = src_df.agg(
        F.count(F.lit(1)).alias("rows_read"),
        F.countDistinct("event_id").alias("distinct_events"),
        F.coalesce(F.sum(F.when(F.col("event_id").isNull() | F.col("event_ts").isNull(), 1)
                         .otherwise(0)), F.lit(0)).alias("null_keys"),
        F.collect_set("event_date").alias("dates"),
    ).first()
    return SourceStats(r["rows_read"], r["distinct_events"], r["null_keys"], set(r["dates"]))


def summarize_result(result) -> ResultStats:
    """One pass over the (cached) result: used by the audit and by the benchmarks."""
    r = result.agg(
        F.count(F.lit(1)).alias("rows"),
        F.coalesce(F.sum("events"), F.lit(0)).alias("events_sum"),
        F.coalesce(F.sum(F.when(F.col("events").isNull() | F.col("active_members").isNull(), 1)
                         .otherwise(0)), F.lit(0)).alias("nulls"),
        F.countDistinct(F.struct("event_date", "country")).alias("distinct_keys"),
        F.collect_set("event_date").alias("dates"),
    ).first()
    return ResultStats(r["rows"], r["events_sum"], r["nulls"], r["distinct_keys"], set(r["dates"]))


def process_dates(spark, src: str, dates: list):
    """Read FULL partitions for `dates`. Returns (cached result, cached source df, SourceStats).

    The source is scanned once: the stats action fills the cache, and the transformation reads it.
    """
    src_df = spark.table(src).filter(F.col("event_date").isin(dates)).cache()
    stats = _source_stats(src_df)
    result = transform(src_df).cache()
    return result, src_df, stats


# ----------------------------------------------------------------------- audit
def audit(src_stats: SourceStats, res_stats: ResultStats) -> None:
    if src_stats.null_keys > 0:
        raise AuditError(f"malformed source data: {src_stats.null_keys} rows with null "
                         "event_id or event_ts")
    if src_stats.rows_read == 0:
        if res_stats.rows != 0:
            raise AuditError("output is not empty although the source partitions are empty")
        return                                    # all rows legitimately deleted
    if res_stats.rows == 0:
        raise AuditError("empty result for non-empty source partitions")
    if res_stats.nulls > 0:
        raise AuditError("null metrics in output")
    if res_stats.rows != res_stats.distinct_keys:
        raise AuditError("duplicate (event_date, country) keys in output")
    if src_stats.distinct_events != res_stats.events_sum:
        raise AuditError(f"row mismatch: {src_stats.distinct_events} distinct source events "
                         f"vs {res_stats.events_sum} in output")


# --------------------------------------------------------------------- publish
def publish(spark, result, target: str, dates: list, present_dates: set) -> None:
    """Replace the output partitions in `dates`.

    Partitions with rows are replaced atomically by one overwritePartitions() commit.
    Partitions that no longer have any source rows are then deleted. These are two commits;
    if the run dies between them the checkpoint has not moved, so the retry finishes the job.
    """
    if present_dates:
        result.writeTo(target).overwritePartitions()
    missing = [d for d in dates if d not in present_dates]
    if missing:
        literals = ", ".join(f"DATE'{d.isoformat()}'" for d in missing)
        spark.sql(f"DELETE FROM {target} WHERE event_date IN ({literals})")


# ------------------------------------------------------------------------ main
def run_incremental(spark, src: str = SRC, target: str = TARGET,
                    name: str = "membership_daily", state: str = STATE) -> dict:
    ensure_state(spark, state)
    ensure_target(spark, target)
    t0 = time.time()
    stage = "detect"
    try:
        last_id = get_checkpoint(spark, name, state)
        cur_id = head_snapshot(spark, src)
        if cur_id is None or last_id == cur_id:
            log.info("event=noop pipeline=%s checkpoint=%s", name, last_id)
            return dict(mode="noop", partitions_scanned=0, partitions_rebuilt=0,
                        rows_scanned=0, seconds=time.time() - t0)

        dates, mode = detect_affected(spark, src, target, last_id, cur_id)
        log.info("event=detected pipeline=%s mode=%s partitions=%d checkpoint=%s head=%s",
                 name, mode, len(dates), last_id, cur_id)

        if not dates:                              # e.g. only compaction snapshots
            stage = "commit"
            commit_checkpoint(spark, name, cur_id, state, expected=last_id)
            return dict(mode=mode, partitions_scanned=0, partitions_rebuilt=0,
                        rows_scanned=0, seconds=time.time() - t0)

        stage = "process"
        result, src_df, src_stats = process_dates(spark, src, dates)
        try:
            stage = "audit"
            res_stats = summarize_result(result)
            audit(src_stats, res_stats)

            stage = "publish"
            assert_checkpoint_unchanged(spark, name, last_id, state)
            publish(spark, result, target, dates, res_stats.dates)

            stage = "commit"                        # only after publish succeeded
            commit_checkpoint(spark, name, cur_id, state, expected=last_id)
        finally:
            result.unpersist()
            src_df.unpersist()

        out = dict(mode=mode, partitions_scanned=len(dates),
                   partitions_rebuilt=len(res_stats.dates),
                   rows_scanned=src_stats.rows_read, seconds=time.time() - t0)
        log.info("event=committed pipeline=%s mode=%s scanned=%d rebuilt=%d rows=%d "
                 "seconds=%.1f checkpoint=%s", name, mode, out["partitions_scanned"],
                 out["partitions_rebuilt"], out["rows_scanned"], out["seconds"], cur_id)
        return out
    except Exception as exc:                        # noqa: BLE001 - re-raised with stage
        log.error("event=failed pipeline=%s stage=%s error=%r", name, stage, exc)
        raise PipelineError(stage, exc) from exc


def main() -> None:
    import argparse
    from .common import configure_logging, ensure_source, get_spark

    ap = argparse.ArgumentParser(description="Run one incremental pipeline pass.")
    ap.add_argument("--src", default=SRC)
    ap.add_argument("--target", default=TARGET)
    ap.add_argument("--state", default=STATE)
    ap.add_argument("--name", default="membership_daily")
    a = ap.parse_args()

    configure_logging()
    spark = get_spark()
    ensure_source(spark, a.src)
    print(run_incremental(spark, a.src, a.target, a.name, a.state))


if __name__ == "__main__":
    main()
