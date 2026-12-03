"""Pure helpers for aggregating and rendering benchmark results (no Spark needed)."""
import statistics
from typing import Iterable, Mapping, Sequence


def summarize_repeats(repeats: Sequence[dict]) -> list[dict]:
    """Collapse per-repeat results into one row per strategy with mean/median timings."""
    keys = [s["key"] for s in repeats[0]["strategies"]]
    full_rows = None
    out = []
    for key in keys:
        runs = [next(s for s in r["strategies"] if s["key"] == key) for r in repeats]
        secs = [x["seconds"] for x in runs]
        row = dict(
            key=key, label=runs[0]["label"], covers_max_delay=runs[0]["covers_max_delay"],
            partitions_scanned=statistics.median(x["partitions_scanned"] for x in runs),
            partitions_rebuilt=statistics.median(x["partitions_rebuilt"] for x in runs),
            rows_scanned=statistics.median(x["rows_scanned"] for x in runs),
            incorrect_partitions=max(x["incorrect_partitions"] for x in runs),
            events_missed=max(x["events_missed"] for x in runs),
            seconds_median=statistics.median(secs), seconds_mean=statistics.fmean(secs),
            repeats=len(runs),
        )
        if key == "full":
            full_rows = row["rows_scanned"]
        out.append(row)
    for row in out:
        row["scan_reduction_vs_full_pct"] = (
            round(100 * (1 - row["rows_scanned"] / full_rows), 1) if full_rows else None)
    return out


def render_markdown(summary: Sequence[dict]) -> str:
    head = ("| Strategy | Covers max delay | Partitions scanned | Partitions rebuilt | Rows scanned "
            "| Scan reduction vs full | Median time (s) | Mean time (s) "
            "| Incorrect partitions | Events missed |")
    sep = "|" + "---|" * 10
    lines = [head, sep]
    for r in summary:
        cov = {True: "yes", False: "no", None: "n/a"}[r["covers_max_delay"]]
        red = "-" if r["scan_reduction_vs_full_pct"] is None else f"{r['scan_reduction_vs_full_pct']}%"
        lines.append(
            f"| {r['label']} | {cov} | {int(r['partitions_scanned'])} | "
            f"{int(r['partitions_rebuilt'])} | {int(r['rows_scanned']):,} | {red} | "
            f"{r['seconds_median']:.1f} | {r['seconds_mean']:.1f} | "
            f"{r['incorrect_partitions']} | {r['events_missed']:,} |")
    return "\n".join(lines)


def rows_by_key(rows: Iterable[Mapping]) -> dict:
    """{(event_date, country): (events, active_members)} from output rows."""
    return {(r["event_date"], r["country"]): (r["events"], r["active_members"]) for r in rows}


def differing_partitions(truth: Mapping, got: Mapping) -> set:
    """Event dates whose rows differ (missing, extra or different values) between two outputs."""
    bad = {k[0] for k in set(truth) ^ set(got)}
    bad |= {k[0] for k in set(truth) & set(got) if truth[k] != got[k]}
    return bad
