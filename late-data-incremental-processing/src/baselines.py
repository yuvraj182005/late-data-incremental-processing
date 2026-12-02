"""Baseline strategies to compare against."""
import time
from datetime import date, timedelta
from .common import SRC, ensure_target
from .pipeline import all_dates, process_dates, publish


def run_full_refresh(spark, src: str, target: str) -> dict:
    ensure_target(spark, target)
    t0 = time.time()
    dates = all_dates(spark, src)
    result, src_df, scanned = process_dates(spark, src, dates)
    publish(result, target)
    result.unpersist(); src_df.unpersist()
    return dict(partitions=len(dates), rows_scanned=scanned, seconds=time.time() - t0)


def run_lookback(spark, src: str, target: str, run_date: date, days: int = 3) -> dict:
    ensure_target(spark, target)
    t0 = time.time()
    dates = [run_date - timedelta(days=i) for i in range(days)]
    result, src_df, scanned = process_dates(spark, src, dates)
    if result.count() > 0:
        publish(result, target)
    result.unpersist(); src_df.unpersist()
    return dict(partitions=len(dates), rows_scanned=scanned, seconds=time.time() - t0)
