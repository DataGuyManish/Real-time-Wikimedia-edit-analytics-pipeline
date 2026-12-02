"""Kafka -> bronze -> silver + quarantine -> per-minute gold, as Delta tables."""
import os

from pyspark.sql import functions as F

import common as c
import transforms as t


def create_if_missing(spark, path, df):
    """Downstream streams need the table to exist before they can start."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], df.schema).write.format("delta").save(path)


def start(df, name, path, mode="append"):
    return (
        df.writeStream.format("delta").outputMode(mode).queryName(name)
        .option("checkpointLocation", f"{c.CHECKPOINTS}/{name}")
        .trigger(processingTime="10 seconds")
        .start(path)
    )


def main():
    spark = c.build_spark("wiki-stream")
    spark.sparkContext.setLogLevel("WARN")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
        .option("subscribe", "wiki.recentchange")
        .option("startingOffsets", "earliest")  # used only when there is no checkpoint
        .option("maxOffsetsPerTrigger", 5000)
        # Fail loudly if Kafka deleted data we have not read yet.
        .option("failOnDataLoss", "true")
        .load()
    )
    bronze_df = t.to_bronze(kafka)
    create_if_missing(spark, c.BRONZE, bronze_df)
    start(bronze_df, "bronze", c.BRONZE)

    bronze = spark.readStream.format("delta").load(c.BRONZE)
    start(t.to_quarantine(bronze), "quarantine", c.QUARANTINE)

    # Create the table from the schema before adding the watermark.
    create_if_missing(spark, c.SILVER, t.to_silver(bronze))
    silver_df = t.deduplicate(t.to_silver(bronze))
    start(silver_df, "silver", c.SILVER)

    silver = spark.readStream.format("delta").load(c.SILVER)
    windowed = t.edits_per_minute(silver.withWatermark("event_time", "10 minutes"))
    # Append mode writes a minute only after the watermark has passed it.
    start(windowed, "gold_minute", c.GOLD_MINUTE)

    print("Streams started. Press Ctrl+C or stop the container to quit.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
