"""OPTIONAL Airflow DAG that schedules one incremental pass.

Not a project dependency and not exercised by the test suite: install Airflow separately
(see https://airflow.apache.org) and make this repo importable on the worker
(for example `pip install -e .` or add the repo root to PYTHONPATH).

Design notes
- max_active_runs=1: the pipeline supports a single writer, so runs must never overlap.
- retries are safe: a failed run leaves output and checkpoint consistent (see docs/ARCHITECTURE.md).
- A failed pass raises PipelineError, so Airflow marks the task failed and alerts as configured.
"""
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task

log = logging.getLogger("incremental.airflow")


@dag(
    dag_id="incremental_late_data_pipeline",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5),
                  "retry_exponential_backoff": True},
    tags=["iceberg", "incremental", "late-data"],
)
def incremental_late_data_pipeline():
    @task(execution_timeout=timedelta(hours=1))
    def run_pass() -> dict:
        from src.common import SRC, STATE, TARGET, configure_logging, ensure_source, get_spark
        from src.pipeline import run_incremental

        configure_logging()
        spark = get_spark(app="airflow-incremental-pass")
        ensure_source(spark, SRC)
        stats = run_incremental(spark, SRC, TARGET, name="membership_daily", state=STATE)
        log.info("event=airflow_pass_done stats=%s", stats)
        return stats

    run_pass()


incremental_late_data_pipeline()
