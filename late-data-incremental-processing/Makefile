.PHONY: install demo test benchmark clean

install:
	pip install -r requirements.txt

demo:
	python -m src.demo

test:
	python -m pytest -q

benchmark:
	python -m benchmarks.run_benchmark --days 30 --events 20000 --late-rate 0.05 --max-delay 10

clean:
	rm -rf warehouse spark-warehouse metastore_db derby.log
