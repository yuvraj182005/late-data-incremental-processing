"""Small end-to-end demo: watch late data get fixed automatically."""
from datetime import date
from .common import SRC, STATE, get_spark, ensure_source
from .generate_events import make_batch, append_batch, day
from .pipeline import run_incremental

BASE = date(2026, 1, 1)
TARGET = "local.db.daily_metrics"


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    # Start clean so every demo run begins with a bootstrap
    for table in (SRC, TARGET, STATE):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    ensure_source(spark)

    for i in range(6):
        d = day(BASE, i)
        append_batch(spark, SRC, make_batch(spark, d, BASE, n_on_time=2000,
                                            late_rate=0.10, max_delay=4))
        stats = run_incremental(spark, SRC, TARGET)
        print(f"day {i} ({d}): mode={stats['mode']:<11} "
              f"partitions rebuilt={stats['partitions']} "
              f"rows scanned={stats['rows_scanned']} ({stats['seconds']:.1f}s)")

    print("\nFinal output:")
    spark.table(TARGET).groupBy("event_date").sum("events").orderBy("event_date").show()


if __name__ == "__main__":
    main()