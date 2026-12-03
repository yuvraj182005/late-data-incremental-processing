"""Spark + Iceberg integration tests. Every test gets its own source/target/state tables.

Each test checks both the published output and the checkpoint.
"""
import os
import tempfile
import uuid
from datetime import date
from types import SimpleNamespace

import pytest
from pyspark.sql import functions as F

from src import pipeline
from src.common import ensure_source, get_spark
from src.generate_events import append_batch, day, make_batch
from benchmarks.stats import differing_partitions, rows_by_key
from src.pipeline import (AuditError, CheckpointConflict, PipelineError, commit_checkpoint,
                          get_checkpoint, head_snapshot, run_incremental, transform)

BASE = date(2026, 1, 1)


@pytest.fixture(scope="session")
def spark():
    s = get_spark(warehouse=os.path.join(tempfile.mkdtemp(), "wh"), app="tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture()
def env(spark):
    uid = uuid.uuid4().hex[:8]
    e = SimpleNamespace(src=f"local.db.src_{uid}", target=f"local.db.tgt_{uid}",
                        state=f"local.ops.state_{uid}", name="t")
    ensure_source(spark, e.src)
    return e


# ---------------------------------------------------------------------- helpers
def run(spark, env):
    return run_incremental(spark, env.src, env.target, env.name, env.state)


def add_batch(spark, env, i, n=300, late_rate=0.2, max_delay=4):
    append_batch(spark, env.src, make_batch(spark, day(BASE, i), BASE, n, late_rate, max_delay))


def checkpoint(spark, env):
    return get_checkpoint(spark, env.name, env.state)


def output(spark, env):
    return spark.table(env.target).orderBy("event_date", "country").collect()


def matches_truth(spark, env) -> bool:
    """Compare in Python (the tables are tiny); avoids Spark's exceptAll rewrite."""
    truth = rows_by_key(transform(spark.table(env.src)).collect())
    got = rows_by_key(spark.table(env.target).collect())
    bad = differing_partitions(truth, got)
    assert not bad, f"output differs from ground truth in partitions: {sorted(bad)}"
    return True


def bootstrap_two_days(spark, env):
    add_batch(spark, env, 0)
    run(spark, env)
    add_batch(spark, env, 1)


def table_name(env) -> str:
    return env.src.removeprefix("local.")


# ------------------------------------------------------------- 1. normal path
def test_normal_incremental_rebuilds_only_new_partition(spark, env):
    add_batch(spark, env, 0, late_rate=0)
    assert run(spark, env)["mode"] == "bootstrap"
    add_batch(spark, env, 1, n=300, late_rate=0)
    s = run(spark, env)
    assert s["mode"] == "incremental"
    assert s["partitions_scanned"] == 1 and s["rows_scanned"] == 300
    assert matches_truth(spark, env)
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)


# ----------------------------------------------------------- 2. late arrivals
def test_late_arrivals_match_full_recompute(spark, env):
    for i in range(5):
        add_batch(spark, env, i)
        run(spark, env)
    assert matches_truth(spark, env)
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)


# ------------------------------------------------------ 3. extremely late data
def test_very_late_record_fixes_old_partition(spark, env):
    for i in range(3):
        add_batch(spark, env, i, late_rate=0)
        run(spark, env)
    old = day(BASE, 0)
    late = (spark.range(50).select(
        F.concat(F.lit("late-"), F.col("id").cast("string")).alias("event_id"),
        (F.col("id") + 90000).alias("member_id"), F.lit("US").alias("country"),
        F.lit(old.isoformat()).cast("timestamp").alias("event_ts"),
        F.lit(old.isoformat()).cast("date").alias("event_date")))
    append_batch(spark, env.src, late)
    s = run(spark, env)
    assert s["mode"] == "incremental" and s["partitions_scanned"] == 1
    assert matches_truth(spark, env)


# ---------------------------------------------------------- 4. empty / no-op
def test_empty_source_is_noop_without_checkpoint(spark, env):
    assert run(spark, env)["mode"] == "noop"
    assert checkpoint(spark, env) is None


def test_second_run_without_new_data_is_noop(spark, env):
    add_batch(spark, env, 0)
    run(spark, env)
    before, cp = output(spark, env), checkpoint(spark, env)
    assert run(spark, env)["mode"] == "noop"
    assert output(spark, env) == before and checkpoint(spark, env) == cp


# ------------------------------------------------------------- 5. idempotency
def test_rerun_after_checkpoint_reset_gives_identical_output(spark, env):
    for i in range(3):
        add_batch(spark, env, i)
        run(spark, env)
    before = output(spark, env)
    spark.sql(f"DELETE FROM {env.state} WHERE pipeline = '{env.name}'")
    assert run(spark, env)["mode"] == "bootstrap"
    assert output(spark, env) == before


# ------------------------------------------------- 6-9. failures and retries
def _assert_untouched(spark, env, before_out, before_cp):
    assert output(spark, env) == before_out
    assert checkpoint(spark, env) == before_cp


def test_transform_failure_leaves_output_and_checkpoint_untouched_and_retry_works(
        spark, env, monkeypatch):
    bootstrap_two_days(spark, env)
    before_out, before_cp = output(spark, env), checkpoint(spark, env)

    def boom(_df):
        raise RuntimeError("injected transform failure")

    with monkeypatch.context() as m:
        m.setattr(pipeline, "transform", boom)
        with pytest.raises(PipelineError) as err:
            run(spark, env)
    assert err.value.stage == "process"
    _assert_untouched(spark, env, before_out, before_cp)

    run(spark, env)                                          # retry succeeds
    assert matches_truth(spark, env)
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)


def test_publish_failure_leaves_output_and_checkpoint_untouched_and_retry_works(
        spark, env, monkeypatch):
    bootstrap_two_days(spark, env)
    before_out, before_cp = output(spark, env), checkpoint(spark, env)

    def boom(*_a, **_k):
        raise RuntimeError("injected publish failure")

    with monkeypatch.context() as m:
        m.setattr(pipeline, "publish", boom)
        with pytest.raises(PipelineError) as err:
            run(spark, env)
    assert err.value.stage == "publish"
    _assert_untouched(spark, env, before_out, before_cp)

    run(spark, env)
    assert matches_truth(spark, env)


def test_checkpoint_failure_after_publish_is_safe_to_retry_without_duplicates(
        spark, env, monkeypatch):
    bootstrap_two_days(spark, env)
    before_cp = checkpoint(spark, env)

    def boom(*_a, **_k):
        raise RuntimeError("injected checkpoint failure")

    with monkeypatch.context() as m:
        m.setattr(pipeline, "commit_checkpoint", boom)
        with pytest.raises(PipelineError) as err:
            run(spark, env)
    assert err.value.stage == "commit"
    assert checkpoint(spark, env) == before_cp               # not advanced
    assert matches_truth(spark, env)                         # but output was already published

    run(spark, env)                                          # retry redoes the same partitions
    assert matches_truth(spark, env)
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)
    out = spark.table(env.target)
    assert out.count() == out.select("event_date", "country").distinct().count()


# ------------------------------------------------- 10. expired snapshots
def test_expired_snapshots_fall_back_to_full_rebuild(spark, env):
    add_batch(spark, env, 0)
    run(spark, env)
    add_batch(spark, env, 1)
    add_batch(spark, env, 2)
    spark.sql(f"CALL local.system.expire_snapshots(table => '{table_name(env)}', "
              "older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1)")
    s = run(spark, env)
    assert s["mode"] == "fallback"
    assert matches_truth(spark, env)
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)


# ------------------------------------------------------ 11. duplicate input
def test_duplicate_input_records_are_counted_once(spark, env):
    rows = make_batch(spark, day(BASE, 0), BASE, 300, 0.0, 1).cache()
    append_batch(spark, env.src, rows)
    append_batch(spark, env.src, rows)                       # same events delivered twice
    run(spark, env)
    distinct_ids = spark.table(env.src).select("event_id").distinct().count()
    total = spark.table(env.target).agg(F.sum("events")).first()[0]
    assert total == distinct_ids == 300
    assert matches_truth(spark, env)


# ------------------------------------------------- 12. updates and deletes
def test_source_update_triggers_full_rebuild(spark, env):
    bootstrap_two_days(spark, env)
    run(spark, env)
    spark.sql(f"UPDATE {env.src} SET country = 'ZZ' WHERE event_date = DATE'{BASE.isoformat()}'")
    s = run(spark, env)
    assert s["mode"] == "mutation"
    assert matches_truth(spark, env)
    assert spark.table(env.target).filter("country = 'ZZ'").count() > 0
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)


def test_source_delete_removes_output_partition(spark, env):
    bootstrap_two_days(spark, env)
    run(spark, env)
    spark.sql(f"DELETE FROM {env.src} WHERE event_date = DATE'{BASE.isoformat()}'")
    s = run(spark, env)
    assert s["mode"] == "mutation"
    assert spark.table(env.target).filter(f"event_date = DATE'{BASE.isoformat()}'").count() == 0
    assert matches_truth(spark, env)


def test_compaction_snapshots_do_not_trigger_rebuilds(spark, env):
    bootstrap_two_days(spark, env)
    run(spark, env)
    before = output(spark, env)
    spark.sql(f"CALL local.system.rewrite_data_files(table => '{table_name(env)}', "
              "options => map('rewrite-all', 'true'))")
    s = run(spark, env)
    assert s["mode"] == "incremental" and s["partitions_scanned"] == 0
    assert output(spark, env) == before
    assert checkpoint(spark, env) == head_snapshot(spark, env.src)


# -------------------------------------------------------- 13. concurrency
def test_stale_checkpoint_commit_is_rejected(spark, env):
    bootstrap_two_days(spark, env)
    run(spark, env)
    cp = checkpoint(spark, env)
    add_batch(spark, env, 2)
    newest = head_snapshot(spark, env.src)
    stale = cp + 1                                           # a value the checkpoint never held
    with pytest.raises(CheckpointConflict):
        commit_checkpoint(spark, env.name, newest, env.state, expected=stale)
    assert checkpoint(spark, env) == cp                      # unchanged


# ------------------------------------------------------- 14. malformed data
def test_malformed_source_rows_fail_the_audit_and_keep_state(spark, env):
    add_batch(spark, env, 0)
    run(spark, env)
    before_out, before_cp = output(spark, env), checkpoint(spark, env)
    bad = spark.range(5).select(
        F.lit(None).cast("string").alias("event_id"), F.col("id").alias("member_id"),
        F.lit("US").alias("country"),
        F.lit(BASE.isoformat()).cast("timestamp").alias("event_ts"),
        F.lit(BASE.isoformat()).cast("date").alias("event_date"))
    append_batch(spark, env.src, bad)
    with pytest.raises(PipelineError) as err:
        run(spark, env)
    assert err.value.stage == "audit" and isinstance(err.value.cause, AuditError)
    _assert_untouched(spark, env, before_out, before_cp)
