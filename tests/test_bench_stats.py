"""Pure-Python tests for benchmark aggregation (no Spark required)."""
from benchmarks.stats import render_markdown, summarize_repeats


def strat(key, label, rows, secs, wrong=0, missed=0, covers=None):
    return dict(key=key, label=label, covers_max_delay=covers, seconds=secs, rows_scanned=rows,
                partitions_scanned=10, partitions_rebuilt=8, incorrect_partitions=wrong,
                events_missed=missed)


def repeat(secs):
    return {"strategies": [
        strat("full", "Full refresh", 1000, secs[0]),
        strat("lookback_3", "3-day lookback", 300, secs[1], wrong=4, missed=55, covers=False),
        strat("incremental", "Snapshot-driven", 600, secs[2]),
    ]}


def test_median_mean_and_reduction():
    s = {r["key"]: r for r in summarize_repeats(
        [repeat((10, 5, 20)), repeat((12, 6, 30)), repeat((11, 7, 25))])}
    assert s["full"]["seconds_median"] == 11
    assert s["incremental"]["seconds_median"] == 25
    assert round(s["incremental"]["seconds_mean"], 2) == 25.0
    assert s["incremental"]["scan_reduction_vs_full_pct"] == 40.0
    assert s["lookback_3"]["incorrect_partitions"] == 4
    assert s["lookback_3"]["events_missed"] == 55


def test_markdown_has_one_row_per_strategy():
    table = render_markdown(summarize_repeats([repeat((10, 5, 20))]))
    assert len(table.splitlines()) == 2 + 3
    assert "3-day lookback | no |" in table
