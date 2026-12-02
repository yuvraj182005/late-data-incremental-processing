"""Snapshot-driven incremental pipeline.

Flow: detect affected partitions -> process full partitions -> audit
      -> publish (partition overwrite) -> commit checkpoint.
"""
import time
from pyspark.sql import functions as F
from .common import SRC, STATE, ensure_state, ensure_target


# ---------------------------------------------------------------- checkpoints
def head_snapshot(spark, table: str) -> int | None:
    """Latest snapshot id of a table with linear history."""
    row = spark.sql(f"""
        SELECT snapshot_id FROM {table}.snapshots
        WHERE snapshot_id NOT IN (
            SELECT parent_id FROM {table}.snapshots WHERE parent_id IS NOT NULL)
        ORDER BY committed_at DESC LIMIT 1
    """).first()
    return row[0] if row else None


def snapshot_exists(spark, table: str, snapshot_id: int) -> bool:
    return spark.sql(
        f"SELECT 1 FROM {table}.snapshots WHERE snapshot_id = {snapshot_id}").count() > 0


def get_checkpoint(spark, name: str, state: str = STATE) -> int | None:
    row = spark.table(state).filter(F.col("pipeline") == name).first()
    return row["last_snapshot_id"] if row else None


def commit_checkpoint(spark, name: str, snapshot_id: int, state: str = STATE) -> None:
    spark.sql(f"""
        MERGE INTO {state} t
        USING (SELECT '{name}' AS p, CAST({snapshot_id} AS BIGINT) AS s,
                      current_timestamp() AS ts) u
        ON t.pipeline = u.p
        WHEN MATCHED THEN UPDATE SET last_snapshot_id = u.s, updated_at = u.ts
        WHEN NOT MATCHED THEN INSERT (pipeline, last_snapshot_id, updated_at)
             VALUES (u.p, u.s, u.ts)
    """)


# ------------------------------------------------------------------ detection
def all_dates(spark, src: str) -> list:
    return sorted(r[0] for r in spark.table(src).select("event_date").distinct().collect())


def detect_affected(spark, src: str, last_id: int | None, cur_id: int):
    """Return (event_dates, mode). mode: bootstrap | incremental | fallback."""
    if last_id is None:
        return all_dates(spark, src), "bootstrap"
    if not snapshot_exists(spark, src, last_id):          # expired snapshot
        return all_dates(spark, src), "fallback"
    changed = (spark.read.format("iceberg")
               .option("start-snapshot-id", last_id)
               .option("end-snapshot-id", cur_id)
               .load(src)
               .select("event_date").distinct().collect())
    return sorted(r[0] for r in changed), "incremental"


# ------------------------------------------------------------------ transform
def transform(df):
    """Dedupe retried events, then aggregate per day and country."""
    return (df.dropDuplicates(["event_id"])
              .groupBy("event_date", "country")
              .agg(F.count("*").alias("events"),
                   F.countDistinct("member_id").alias("active_members")))


def process_dates(spark, src: str, dates: list):
    """Read FULL partitions for the given dates. Returns (result_df, src_df, rows_scanned)."""
    src_df = spark.table(src).filter(F.col("event_date").isin(dates)).cache()
    scanned = src_df.count()
    result = transform(src_df).cache()
    return result, src_df, scanned


# ---------------------------------------------------------------------- audit
class AuditError(RuntimeError):
    pass


def audit(result, src_df) -> None:
    if result.count() == 0:
        raise AuditError("empty result")
    if result.filter("events IS NULL OR active_members IS NULL").count() > 0:
        raise AuditError("null metrics")
    if (result.groupBy("event_date", "country").count().filter("count > 1").count() > 0):
        raise AuditError("duplicate keys")
    expected = src_df.select("event_id").distinct().count()
    got = result.agg(F.sum("events")).first()[0]
    if expected != got:
        raise AuditError(f"row mismatch: expected {expected}, got {got}")


# -------------------------------------------------------------------- publish
def publish(result, target: str) -> None:
    """Atomic overwrite of only the partitions present in `result`."""
    result.writeTo(target).overwritePartitions()


# ----------------------------------------------------------------------- main
def run_incremental(spark, src: str = SRC, target: str = "local.db.daily_metrics",
                    name: str = "membership_daily", state: str = STATE) -> dict:
    ensure_state(spark, state)
    ensure_target(spark, target)
    t0 = time.time()

    last_id = get_checkpoint(spark, name, state)
    cur_id = head_snapshot(spark, src)
    if cur_id is None or last_id == cur_id:
        return dict(mode="noop", partitions=0, rows_scanned=0, seconds=time.time() - t0)

    dates, mode = detect_affected(spark, src, last_id, cur_id)
    if not dates:
        commit_checkpoint(spark, name, cur_id, state)
        return dict(mode=mode, partitions=0, rows_scanned=0, seconds=time.time() - t0)

    result, src_df, scanned = process_dates(spark, src, dates)
    audit(result, src_df)
    publish(result, target)
    commit_checkpoint(spark, name, cur_id, state)    # only after publish succeeds
    result.unpersist(); src_df.unpersist()
    return dict(mode=mode, partitions=len(dates), rows_scanned=scanned,
                seconds=time.time() - t0)
