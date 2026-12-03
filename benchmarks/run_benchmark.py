"""Compare full refresh, N-day lookback, and snapshot-driven incremental.

Reports rows scanned, runtime and CORRECTNESS vs a ground-truth full recompute.
"""
import argparse, tempfile, os
from datetime import date
from src.common import SRC, get_spark, ensure_source
from src.generate_events import make_batch, append_batch, day
from src.pipeline import run_incremental, transform
from src.baselines import run_full_refresh, run_lookback

BASE = date(2026, 1, 1)


def wrong_partitions(spark, target: str) -> int:
    truth = transform(spark.table(SRC))
    got = spark.table(target)
    diff = truth.exceptAll(got).unionByName(got.exceptAll(truth))
    return diff.select("event_date").distinct().count()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--events", type=int, default=20000)
    ap.add_argument("--late-rate", type=float, default=0.05)
    ap.add_argument("--max-delay", type=int, default=10)
    ap.add_argument("--lookback", type=int, default=3)
    ap.add_argument("--skew", type=float, default=1.0,
                    help="1.0 = uniform lateness; higher = mostly ~1 day late with a long tail")
    a = ap.parse_args()

    wh = os.path.join(tempfile.mkdtemp(), "wh")
    spark = get_spark(warehouse=wh, app="benchmark")
    spark.sparkContext.setLogLevel("ERROR")
    ensure_source(spark)

    T = dict(inc="local.db.m_inc", look="local.db.m_look", full="local.db.m_full")
    tot = {k: dict(rows=0, secs=0.0, parts=0) for k in T}

    for i in range(a.days):
        d = day(BASE, i)
        append_batch(spark, SRC, make_batch(spark, d, BASE, a.events, a.late_rate,
                                            a.max_delay, skew=a.skew))

        s = run_incremental(spark, SRC, T["inc"], name="bench")
        tot["inc"]["rows"] += s["rows_scanned"]; tot["inc"]["secs"] += s["seconds"]
        tot["inc"]["parts"] += s["partitions"]

        s = run_lookback(spark, SRC, T["look"], d, a.lookback)
        tot["look"]["rows"] += s["rows_scanned"]; tot["look"]["secs"] += s["seconds"]
        tot["look"]["parts"] += s["partitions"]

        s = run_full_refresh(spark, SRC, T["full"])
        tot["full"]["rows"] += s["rows_scanned"]; tot["full"]["secs"] += s["seconds"]
        tot["full"]["parts"] += s["partitions"]
        print(f"day {i + 1}/{a.days} done")

    names = {"full": "Full refresh", "look": f"{a.lookback}-day lookback",
             "inc": "Snapshot-driven (this repo)"}
    lines = ["| Strategy | Partitions rebuilt | Rows scanned | Runtime (s) | Incorrect partitions |",
             "|---|---|---|---|---|"]
    for k in ("full", "look", "inc"):
        lines.append(f"| {names[k]} | {tot[k]['parts']} | {tot[k]['rows']:,} | "
                     f"{tot[k]['secs']:.1f} | {wrong_partitions(spark, T[k])} |")
    table = "\n".join(lines)
    print("\n" + table)
    with open("benchmarks/results.md", "w") as f:
        f.write(f"Config: days={a.days}, events/day={a.events}, late-rate={a.late_rate}, "
                f"max-delay={a.max_delay}, lookback={a.lookback}, skew={a.skew}\n\n{table}\n")


if __name__ == "__main__":
    main()