Config: days=45, events/day=20000, late-rate=0.002, max-delay=30, skew=8.0, lookbacks=[3, 31], repeats=3, seed=7

Dataset: 901,652 source rows in 45 partitions

Environment: Python 3.10.12, PySpark 3.5.1, Java 17.0.21.1, 12 CPUs, Linux-6.18.58.1-microsoft-standard-WSL2-x86_64-with-glibc2.35

| Strategy | Covers max delay | Partitions scanned | Partitions rebuilt | Rows scanned | Scan reduction vs full | Median time (s) | Mean time (s) | Incorrect partitions | Events missed |
|---|---|---|---|---|---|---|---|---|---|
| Full refresh | n/a | 1035 | 1035 | 20,735,683 | 0.0% | 112.7 | 110.5 | 0 | 0 |
| 3-day lookback | no | 135 | 132 | 2,642,383 | 87.3% | 43.1 | 52.7 | 42 | 400 |
| 31-day lookback | yes | 1395 | 930 | 18,631,364 | 10.1% | 92.9 | 92.5 | 0 | 0 |
| Snapshot-driven (this repo) | n/a | 408 | 408 | 8,172,217 | 60.6% | 98.3 | 100.1 | 0 | 0 |
