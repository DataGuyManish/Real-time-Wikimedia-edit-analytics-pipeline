import os

import pyspark
from pyspark.sql import SparkSession

LAKE = os.getenv("LAKE_PATH", "/lake")
BRONZE = f"{LAKE}/bronze/events"
SILVER = f"{LAKE}/silver/events"
QUARANTINE = f"{LAKE}/quarantine/events"
GOLD_MINUTE = f"{LAKE}/gold/edits_per_minute"
CHECKPOINTS = f"{LAKE}/checkpoints"


def build_spark(app_name: str) -> SparkSession:
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    kafka = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    return configure_spark_with_delta_pip(builder, extra_packages=[kafka]).getOrCreate()
