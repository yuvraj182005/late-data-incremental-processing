import tempfile, os
from datetime import date
import pytest
from pyspark.sql import functions as F
from src.common import SRC, get_spark, ensure_source
from src.generate_events import make_batch, append_batch, day
from src.pipeline import run_incremental, transform

BASE = date(2026, 1, 1)
TARGET = "local.db.t_metrics"


@pytest.fixture(scope="module")
def spark():
    s = get_spark(warehouse=os.path.join(tempfile.mkdtemp(), "wh"), app="tests")
    s.sparkContext.setLogLevel("ERROR")
    ensure_source(s)
    yield s
    s.stop()


def matches_truth(spark) -> bool:
    truth = transform(spark.table(SRC))
    got = spark.table(TARGET)
    return truth.exceptAll(got).count() == 0 and got.exceptAll(truth).count() == 0


def test_end_to_end_with_late_data_matches_full_recompute(spark):
    for i in range(5):
        append_batch(spark, SRC, make_batch(spark, day(BASE, i), BASE, 500, 0.2, 4))
        run_incremental(spark, SRC, TARGET, name="t")
    assert matches_truth(spark)


def test_noop_when_nothing_new(spark):
    assert run_incremental(spark, SRC, TARGET, name="t")["mode"] == "noop"


def test_idempotent_rerun(spark):
    before = spark.table(TARGET).orderBy("event_date", "country").collect()
    spark.sql("DELETE FROM local.ops.pipeline_state WHERE pipeline = 't'")  # force rerun
    run_incremental(spark, SRC, TARGET, name="t")
    after = spark.table(TARGET).orderBy("event_date", "country").collect()
    assert before == after


def test_very_late_record_fixes_old_partition(spark):
    old = day(BASE, 0)
    late = (spark.range(50)
            .select(F.concat(F.lit("late-"), F.col("id").cast("string")).alias("event_id"),
                    (F.col("id") + 90000).alias("member_id"),
                    F.lit("US").alias("country"),
                    F.lit(old.isoformat()).cast("timestamp").alias("event_ts"),
                    F.lit(old.isoformat()).cast("date").alias("event_date")))
    append_batch(spark, SRC, late)
    stats = run_incremental(spark, SRC, TARGET, name="t")
    assert stats["mode"] == "incremental" and stats["partitions"] == 1
    assert matches_truth(spark)
