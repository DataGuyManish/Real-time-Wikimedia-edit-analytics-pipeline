"""Pure DataFrame logic. No Kafka or Delta here, so it can be unit tested."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

EVENT_SCHEMA = """
    meta STRUCT<id: STRING, dt: STRING, domain: STRING>,
    type STRING, wiki STRING, title STRING, user STRING, bot BOOLEAN,
    namespace INT, length STRUCT<old: BIGINT, new: BIGINT>
"""


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Keep the message exactly as received, plus where it came from."""
    return kafka_df.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_time"),
        F.current_timestamp().alias("ingested_at"),
    )


def parse(bronze: DataFrame) -> DataFrame:
    """Parse the JSON and attach error_reason (null means the row is valid)."""
    df = bronze.withColumn("e", F.from_json("raw_value", EVENT_SCHEMA))
    # try_to_timestamp returns null for a bad date instead of stopping the job.
    df = df.withColumn("event_time", F.try_to_timestamp(F.col("e.meta.dt")))
    reason = (
        F.when(F.col("e.meta.id").isNull(), "bad_json_or_missing_id")
        .when(F.col("event_time").isNull(), "bad_or_missing_time")
        .when(F.col("e.type").isNull(), "missing_type")
        .when(F.col("e.wiki").isNull(), "missing_wiki")
    )
    return df.withColumn("error_reason", reason)


def to_silver(bronze: DataFrame) -> DataFrame:
    return parse(bronze).filter("error_reason IS NULL").select(
        F.col("e.meta.id").alias("event_id"),
        "event_time",
        F.col("e.type").alias("event_type"),
        F.col("e.wiki").alias("wiki"),
        F.col("e.title").alias("title"),
        F.col("e.user").alias("user_name"),
        F.coalesce(F.col("e.bot"), F.lit(False)).alias("is_bot"),
        F.col("e.namespace").alias("namespace"),
        (F.col("e.length.new") - F.coalesce(F.col("e.length.old"), F.lit(0))).alias("bytes_changed"),
        "kafka_time",
        F.current_timestamp().alias("processed_at"),
    )


def to_quarantine(bronze: DataFrame) -> DataFrame:
    return parse(bronze).filter("error_reason IS NOT NULL").select(
        "raw_value", "error_reason", "topic", "partition", "offset", "ingested_at"
    )


def deduplicate(silver_stream: DataFrame, delay: str = "10 minutes") -> DataFrame:
    """Streaming only. Removes repeats that arrive within the watermark delay."""
    return silver_stream.withWatermark("event_time", delay).dropDuplicatesWithinWatermark(["event_id"])


def edits_per_minute(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("event_type").isin("edit", "new"))
        .groupBy(F.window("event_time", "1 minute").alias("w"), "wiki", "is_bot")
        .agg(F.count("*").alias("edits"))
        .select(F.col("w.start").alias("minute_start"), "wiki", "is_bot", "edits")
    )


def daily_summary(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("event_type").isin("edit", "new"))
        .groupBy(F.to_date("event_time").alias("event_date"), "wiki")
        .agg(
            F.count("*").alias("edits"),
            F.sum(F.col("is_bot").cast("int")).alias("bot_edits"),
            F.countDistinct("user_name").alias("unique_users"),
            F.coalesce(F.sum("bytes_changed"), F.lit(0)).alias("net_bytes"),
        )
    )
