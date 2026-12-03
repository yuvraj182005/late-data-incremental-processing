"""Baseline strategies to compare against. Neither audits nor checkpoints."""
import time
from datetime import date, timedelta

from .common import ensure_target
from .pipeline import all_dates, process_dates, summarize_result


def _finish(spark, result, src_df, target, dates, stats, t0) -> dict:
    present = summarize_result(result).dates
    if present:
        result.writeTo(target).overwritePartitions()
    seconds = time.time() - t0
    result.unpersist()
    src_df.unpersist()
    return dict(partitions_scanned=len(dates), partitions_rebuilt=len(present),
                rows_scanned=stats.rows_read, seconds=seconds)


def run_full_refresh(spark, src: str, target: str) -> dict:
    ensure_target(spark, target)
    t0 = time.time()
    dates = all_dates(spark, src)
    result, src_df, stats = process_dates(spark, src, dates)
    return _finish(spark, result, src_df, target, dates, stats, t0)


def run_lookback(spark, src: str, target: str, run_date: date, days: int) -> dict:
    """Rebuild run_date and the previous days-1 days (days partitions in total)."""
    ensure_target(spark, target)
    t0 = time.time()
    dates = [run_date - timedelta(days=i) for i in range(days)]
    result, src_df, stats = process_dates(spark, src, dates)
    return _finish(spark, result, src_df, target, dates, stats, t0)
