"""Reproducible benchmark: full refresh vs fixed lookback vs snapshot-driven incremental.

Each repeat regenerates the same synthetic data (fixed seed), runs every strategy day by day,
then compares each strategy's final output with a ground-truth recompute of the source.
Results are written as JSON, CSV and Markdown under --out-dir.
"""
import argparse
import csv
import json
import os
import platform
import sys
import tempfile
from datetime import date

import pyspark
from pyspark.sql import functions as F

from src.baselines import run_full_refresh, run_lookback
from src.common import ICEBERG_PKG, configure_logging, ensure_source, get_spark
from src.generate_events import append_batch, day, make_batch
from src.pipeline import all_dates, run_incremental, transform
from .stats import render_markdown, summarize_repeats

BASE = date(2026, 1, 1)
FIELDS = ("seconds", "rows_scanned", "partitions_scanned", "partitions_rebuilt")


def correctness(spark, src: str, target: str, truth, truth_events: int) -> tuple[int, int]:
    """(output partitions that differ from ground truth, events missing from the output)."""
    got = spark.table(target)
    diff = truth.exceptAll(got).unionByName(got.exceptAll(truth))
    wrong = diff.select("event_date").distinct().count()
    out_events = got.agg(F.coalesce(F.sum("events"), F.lit(0))).first()[0]
    return wrong, max(truth_events - out_events, 0)


def run_repeat(spark, a, lookbacks: list[int], rep: int) -> dict:
    src = f"local.db.bench_src_r{rep}"
    state = f"local.ops.bench_state_r{rep}"
    ensure_source(spark, src)

    strategies = [("full", "Full refresh", None)]
    strategies += [(f"lookback_{k}", f"{k}-day lookback", k >= a.max_delay + 1) for k in lookbacks]
    strategies += [("incremental", "Snapshot-driven (this repo)", None)]
    target = {key: f"local.db.bench_{key}_r{rep}" for key, _, _ in strategies}
    tot = {key: {f: 0 for f in FIELDS} for key, _, _ in strategies}

    def add(key: str, stats: dict) -> None:
        for f in FIELDS:
            tot[key][f] += stats[f]

    for i in range(a.days):
        d = day(BASE, i)
        append_batch(spark, src, make_batch(spark, d, BASE, a.events, a.late_rate,
                                            a.max_delay, seed=a.seed, skew=a.skew))
        add("incremental", run_incremental(spark, src, target["incremental"],
                                           name="bench", state=state))
        for k in lookbacks:
            add(f"lookback_{k}", run_lookback(spark, src, target[f"lookback_{k}"], d, k))
        add("full", run_full_refresh(spark, src, target["full"]))
        print(f"  repeat {rep + 1}/{a.repeats}: day {i + 1}/{a.days}", flush=True)

    truth = transform(spark.table(src)).cache()
    truth_events = truth.agg(F.coalesce(F.sum("events"), F.lit(0))).first()[0]
    results = []
    for key, label, covers in strategies:
        wrong, missed = correctness(spark, src, target[key], truth, truth_events)
        results.append(dict(key=key, label=label, covers_max_delay=covers,
                            incorrect_partitions=wrong, events_missed=missed, **tot[key]))
    return dict(
        repeat=rep + 1, strategies=results,
        dataset=dict(source_rows=spark.table(src).count(),
                     partitions=len(all_dates(spark, src)),
                     ground_truth_events=truth_events))


def environment(spark) -> dict:
    return dict(python=sys.version.split()[0], platform=platform.platform(),
                cpu_count=os.cpu_count(), pyspark=pyspark.__version__,
                java=spark._jvm.System.getProperty("java.version"),
                iceberg_runtime=ICEBERG_PKG, spark_master="local[*]")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--days", type=int, default=20)
    ap.add_argument("--events", type=int, default=5000, help="on-time events per day")
    ap.add_argument("--late-rate", type=float, default=0.05)
    ap.add_argument("--max-delay", type=int, default=10, help="maximum lateness in days")
    ap.add_argument("--skew", type=float, default=1.0,
                    help="1.0 = uniform lateness; higher = mostly ~1 day late with a long tail")
    ap.add_argument("--lookbacks", default="3,11",
                    help="comma-separated lookback sizes in days; a lookback covers the max "
                         "delay only if it is >= max-delay + 1")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--tag", default="run")
    ap.add_argument("--out-dir", default="benchmarks/results")
    a = ap.parse_args()
    lookbacks = [int(x) for x in a.lookbacks.split(",") if x.strip()]

    configure_logging(30)                      # warnings only; keep benchmark output readable
    spark = get_spark(warehouse=os.path.join(tempfile.mkdtemp(), "wh"), app="benchmark")
    spark.sparkContext.setLogLevel("ERROR")

    repeats = [run_repeat(spark, a, lookbacks, r) for r in range(a.repeats)]
    summary = summarize_repeats(repeats)
    table = render_markdown(summary)

    config = {k: v for k, v in vars(a).items() if k not in ("out_dir",)}
    config["lookbacks"] = lookbacks
    payload = dict(config=config, environment=environment(spark),
                   dataset=repeats[0]["dataset"], repeats=repeats, summary=summary)

    os.makedirs(a.out_dir, exist_ok=True)
    base = os.path.join(a.out_dir, a.tag)
    with open(base + ".json", "w") as f:
        json.dump(payload, f, indent=2, default=str)
    with open(base + ".csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0].keys()))
        w.writeheader()
        w.writerows(summary)
    env = payload["environment"]
    header = (f"Config: days={a.days}, events/day={a.events}, late-rate={a.late_rate}, "
              f"max-delay={a.max_delay}, skew={a.skew}, lookbacks={lookbacks}, "
              f"repeats={a.repeats}, seed={a.seed}\n\n"
              f"Dataset: {payload['dataset']['source_rows']:,} source rows in "
              f"{payload['dataset']['partitions']} partitions\n\n"
              f"Environment: Python {env['python']}, PySpark {env['pyspark']}, Java {env['java']}, "
              f"{env['cpu_count']} CPUs, {env['platform']}\n\n")
    with open(base + ".md", "w") as f:
        f.write(header + table + "\n")
    print("\n" + header + table)
    print(f"\nSaved {base}.json / .csv / .md")


if __name__ == "__main__":
    main()
