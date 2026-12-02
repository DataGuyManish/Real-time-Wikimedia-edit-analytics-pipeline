"""Run by Airflow:  batch_job.py check   |   batch_job.py load"""
import os
import sys

from pyspark.sql import functions as F

import common as c
import transforms as t

MAX_BAD_RATIO = 0.05


def quality_problems(silver, quarantine_count: int) -> list:
    total = silver.count()
    if total == 0:
        return ["silver table is empty"]
    problems = []
    nulls = silver.filter("event_id IS NULL OR event_time IS NULL OR wiki IS NULL").count()
    if nulls:
        problems.append(f"{nulls} rows with null key columns")
    duplicates = total - silver.select("event_id").distinct().count()
    if duplicates:
        problems.append(f"{duplicates} duplicate event_id rows")
    ratio = quarantine_count / (total + quarantine_count)
    if ratio > MAX_BAD_RATIO:
        problems.append(f"quarantine ratio {ratio:.1%} is above {MAX_BAD_RATIO:.0%}")
    return problems


def replace_table(cur, table, columns, rows):
    """Delete and insert in one transaction, so reruns never double count."""
    from psycopg2.extras import execute_values

    cur.execute(f"DELETE FROM {table}")
    if rows:
        execute_values(cur, f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s", rows)


def load(daily, minute, dsn):
    import psycopg2

    # Aggregates are small, so collecting them to the driver is fine here.
    daily_rows = [tuple(r) for r in daily.collect()]
    minute_rows = [tuple(r) for r in minute.collect()]
    conn = psycopg2.connect(dsn)
    try:
        with conn, conn.cursor() as cur:
            replace_table(cur, "daily_wiki_summary", daily.columns, daily_rows)
            replace_table(cur, "edits_per_minute", minute.columns, minute_rows)
    finally:
        conn.close()
    print(f"Loaded {len(daily_rows)} daily rows and {len(minute_rows)} minute rows")


def main(step):
    spark = c.build_spark(f"wiki-batch-{step}")
    spark.sparkContext.setLogLevel("WARN")
    read = lambda path: spark.read.format("delta").load(path)
    silver = read(c.SILVER)

    if step == "check":
        problems = quality_problems(silver, read(c.QUARANTINE).count())
        if problems:
            sys.exit("QUALITY CHECK FAILED: " + "; ".join(problems))
        print("Quality checks passed")
    else:
        minute = read(c.GOLD_MINUTE).filter(
            F.col("minute_start") >= F.current_timestamp() - F.expr("INTERVAL 24 HOURS"))
        # Format timestamps as UTC text to avoid time zone shifts during collect().
        minute = minute.withColumn(
            "minute_start", F.date_format("minute_start", "yyyy-MM-dd HH:mm:ssXXX"))
        load(t.daily_summary(silver), minute, os.environ["PG_DSN"])


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("check", "load"):
        sys.exit("usage: batch_job.py check|load")
    main(sys.argv[1])
