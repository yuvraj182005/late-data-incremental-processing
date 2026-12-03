Config: days=20, events/day=5000, late-rate=0.05, max-delay=10, skew=4.0, lookbacks=[3, 11], repeats=3, seed=7

Dataset: 104,342 source rows in 20 partitions

Environment: Python 3.10.12, PySpark 3.5.1, Java 17.0.21.1, 12 CPUs, Linux-6.18.58.1-microsoft-standard-WSL2-x86_64-with-glibc2.35

| Strategy | Covers max delay | Partitions scanned | Partitions rebuilt | Rows scanned | Scan reduction vs full | Median time (s) | Mean time (s) | Incorrect partitions | Events missed |
|---|---|---|---|---|---|---|---|---|---|
| Full refresh | n/a | 210 | 210 | 1,090,696 | 0.0% | 22.8 | 22.8 | 0 | 0 |
| 3-day lookback | no | 60 | 57 | 290,666 | 73.4% | 13.1 | 13.8 | 17 | 1,218 |
| 11-day lookback | yes | 220 | 165 | 854,277 | 21.7% | 18.0 | 18.3 | 0 | 0 |
| Snapshot-driven (this repo) | n/a | 165 | 165 | 854,277 | 21.7% | 29.9 | 33.0 | 0 | 0 |
