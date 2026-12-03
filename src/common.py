"""Shared Spark/Iceberg setup, logging and table definitions."""
import logging
import os

from pyspark.sql import SparkSession

ICEBERG_PKG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"
CATALOG = "local"

SRC = f"{CATALOG}.db.raw_events"
TARGET = f"{CATALOG}.db.daily_metrics"
STATE = f"{CATALOG}.ops.pipeline_state"


def configure_logging(level: int = logging.INFO) -> None:
    """Plain key=value logging; call once from an entry point."""
    logging.basicConfig(level=level,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)


def get_spark(warehouse: str | None = None, app: str = "incremental-etl") -> SparkSession:
    warehouse = warehouse or os.environ.get("WAREHOUSE", os.path.abspath("warehouse"))
    return (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.jars.packages", ICEBERG_PKG)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def ensure_source(spark, table: str = SRC) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            event_id    STRING,
            member_id   BIGINT,
            country     STRING,
            event_ts    TIMESTAMP,
            event_date  DATE
        ) USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ('write.spark.fanout.enabled'='true')
    """)


def ensure_target(spark, table: str = TARGET) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            event_date     DATE,
            country        STRING,
            events         BIGINT,
            active_members BIGINT
        ) USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ('write.spark.fanout.enabled'='true')
    """)


def ensure_state(spark, table: str = STATE) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.ops")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            pipeline         STRING,
            last_snapshot_id BIGINT,
            updated_at       TIMESTAMP
        ) USING iceberg
    """)
