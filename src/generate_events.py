"""Synthetic event generator with configurable late arrivals."""
from datetime import date, timedelta
from pyspark.sql import functions as F

COUNTRIES = ["US", "IN", "BR", "GB", "DE"]


def make_batch(spark, arrival_date: date, base_date: date, n_on_time: int,
               late_rate: float = 0.05, max_delay: int = 10, seed: int = 7,
               skew: float = 1.0):
    """Events that ARRIVE on `arrival_date`.

    n_on_time events belong to arrival_date itself. An extra n_on_time * late_rate
    events belong to earlier days (1..max_delay days late) and are the late arrivals.

    skew controls how late data is distributed:
      1.0  -> uniform over 1..max_delay days (worst case for incremental processing)
      >1.0 -> most late events are only ~1 day late, with a long tail of older ones
              (closer to real-world behavior)
    """
    n_late = int(n_on_time * late_rate)
    total = n_on_time + n_late
    tag = arrival_date.strftime("%Y%m%d")
    seed = seed + arrival_date.toordinal()

    df = (
        spark.range(total)
        .withColumn("delay",
                    F.when(F.col("id") < n_on_time, F.lit(0))
                     .otherwise(1 + F.floor(F.pow(F.rand(seed), F.lit(float(skew)))
                                            * max_delay).cast("int")))
        .withColumn("event_date", F.expr(f"date_sub(DATE'{arrival_date.isoformat()}', delay)"))
        .filter(F.col("event_date") >= F.lit(base_date.isoformat()).cast("date"))
        .withColumn("event_id", F.concat(F.lit(f"{tag}-"), F.col("id").cast("string")))
        .withColumn("member_id", F.floor(F.rand(seed + 1) * 10000).cast("long"))
        .withColumn("country", F.array(*[F.lit(c) for c in COUNTRIES])
                    [F.floor(F.rand(seed + 2) * len(COUNTRIES)).cast("int")])
        .withColumn("event_ts",
                    (F.col("event_date").cast("timestamp").cast("long")
                     + F.floor(F.rand(seed + 3) * 86399)).cast("timestamp"))
        .select("event_id", "member_id", "country", "event_ts", "event_date")
    )
    return df


def append_batch(spark, src: str, df) -> None:
    """One append == one Iceberg snapshot on the source table."""
    df.writeTo(src).append()


def day(base: date, i: int) -> date:
    return base + timedelta(days=i)