.PHONY: install demo test test-fast benchmark-dense benchmark-sparse clean

install:
	pip install -r requirements.txt

demo:
	python -m src.demo

test:
	python -m pytest -q

# Pure-Python tests only (no Spark/Java needed)
test-fast:
	python -m pytest -q tests/test_snapshots.py tests/test_bench_stats.py

# Dense lateness: 3-day lookback is too short, 11-day lookback covers the 10-day max delay
benchmark-dense:
	python -m benchmarks.run_benchmark --tag dense --days 20 --events 5000 \
		--late-rate 0.05 --max-delay 10 --skew 4 --lookbacks 3,11 --repeats 3

# Sparse long-tail lateness: a safe lookback must be long (31 days) although few partitions change
benchmark-sparse:
	python -m benchmarks.run_benchmark --tag sparse --days 45 --events 20000 \
		--late-rate 0.002 --max-delay 30 --skew 8 --lookbacks 3,31 --repeats 3

clean:
	rm -rf warehouse spark-warehouse metastore_db derby.log
