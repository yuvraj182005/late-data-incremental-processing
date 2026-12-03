"""Small end-to-end demo: watch late data get fixed automatically."""
from datetime import date

from .common import SRC, TARGET, STATE, configure_logging, ensure_source, get_spark
from .generate_events import append_batch, day, make_batch
from .pipeline import run_incremental

BASE = date(2026, 1, 1)


def main() -> None:
    configure_logging()
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    for table in (SRC, TARGET, STATE):          # start clean: day 0 is always a bootstrap
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    ensure_source(spark)

    for i in range(6):
        d = day(BASE, i)
        append_batch(spark, SRC, make_batch(spark, d, BASE, n_on_time=2000,
                                            late_rate=0.10, max_delay=4))
        s = run_incremental(spark, SRC, TARGET)
        print(f"day {i} ({d}): mode={s['mode']:<11} scanned={s['partitions_scanned']} "
              f"rebuilt={s['partitions_rebuilt']} rows={s['rows_scanned']} ({s['seconds']:.1f}s)")

    print("\nFinal output:")
    spark.table(TARGET).groupBy("event_date").sum("events").orderBy("event_date").show()


if __name__ == "__main__":
    main()
