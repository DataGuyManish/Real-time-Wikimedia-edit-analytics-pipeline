"""Checks for lost or duplicate records and prints your own performance numbers."""
from pyspark.sql import functions as F

import common as c


def offset_report(bronze):
    """Per partition: missing = gaps in offsets, duplicate = same offset stored twice."""
    return bronze.groupBy("partition").agg(
        F.min("offset").alias("first"), F.max("offset").alias("last"),
        F.count("*").alias("rows"), F.countDistinct("offset").alias("distinct"),
    ).select(
        "partition", "first", "last", "rows",
        (F.col("last") - F.col("first") + 1 - F.col("distinct")).alias("missing"),
        (F.col("rows") - F.col("distinct")).alias("duplicate"),
    ).orderBy("partition")


def main():
    spark = c.build_spark("wiki-verify")
    spark.sparkContext.setLogLevel("WARN")
    read = lambda path: spark.read.format("delta").load(path)
    # Cache and materialize once, because the live stream keeps adding rows.
    # Every number below then comes from the same snapshot.
    bronze, silver = read(c.BRONZE).cache(), read(c.SILVER).cache()
    bronze.count()
    silver.count()

    print("Bronze offsets (missing and duplicate should both be 0):")
    offset_report(bronze).show()
    total = silver.count()
    print("Bronze rows:", bronze.count())
    print("Silver rows:", total)
    print("Silver duplicate event_ids:", total - silver.select("event_id").distinct().count())
    print("Quarantined rows:", read(c.QUARANTINE).count())

    if total:
        print("Kafka-to-silver latency in seconds (includes any downtime backlog):")
        silver.select(
            (F.col("processed_at").cast("double") - F.col("kafka_time").cast("double")).alias("s")
        ).agg(F.percentile_approx("s", 0.5).alias("p50"),
              F.percentile_approx("s", 0.95).alias("p95")).show()
        r = bronze.agg(F.count("*").alias("n"), F.min("kafka_time").alias("a"),
                       F.max("kafka_time").alias("b")).first()
        seconds = (r.b - r.a).total_seconds()
        if seconds:
            print(f"Average input rate: {r.n / seconds:.1f} events/sec over {seconds / 60:.1f} min"
                  " (this is the stream's rate, not your pipeline's maximum)")


if __name__ == "__main__":
    main()
