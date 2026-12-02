import json
from datetime import datetime
from pathlib import Path

import batch_job
import producer
import transforms as t
import verify

SAMPLE = (Path(__file__).parent.parent / "sample" / "events.jsonl").read_text().splitlines()


def bronze_from(spark, lines):
    now = datetime(2026, 12, 1, 10, 1)
    rows = [(v, "wiki.recentchange", 0, i, now, now) for i, v in enumerate(lines)]
    return spark.createDataFrame(rows, "raw_value string, topic string, partition int, "
                                       "offset long, kafka_time timestamp, ingested_at timestamp")


def event(event_id, time):
    return json.dumps({"meta": {"id": event_id, "dt": time}, "type": "edit",
                       "wiki": "enwiki", "title": "x", "user": "u", "bot": False})


def test_sse_parsing():
    lines = [":ok", "", "event: message", "id: abc", "data: {\"a\": 1}", ""]
    assert list(producer.parse_sse(lines)) == [("abc", '{"a": 1}')]


def test_prepare_skips_canary_and_keeps_bad_input():
    assert producer.prepare('{"meta": {"domain": "canary"}}') is None
    assert producer.prepare("not json") == (None, "not json")
    assert producer.prepare(SAMPLE[0])[0] == "enwiki:Sample page 1"


def test_valid_and_bad_rows_are_split(spark):
    bronze = bronze_from(spark, SAMPLE[:8])
    assert t.to_silver(bronze).count() == 6  # still includes one repeat
    reasons = {r.error_reason for r in t.to_quarantine(bronze).collect()}
    assert reasons == {"bad_json_or_missing_id", "bad_or_missing_time"}


def test_summaries(spark):
    silver = t.to_silver(bronze_from(spark, SAMPLE[:8])).dropDuplicates(["event_id"])
    rows = {r.wiki: r for r in t.daily_summary(silver).collect()}
    assert (rows["enwiki"].edits, rows["enwiki"].bot_edits) == (3, 1)  # 'log' is excluded
    assert rows["frwiki"].edits == 1
    assert sum(r.edits for r in t.edits_per_minute(silver).collect()) == 4


def test_quality_checks(spark):
    silver = t.to_silver(bronze_from(spark, SAMPLE[:8]))
    problems = batch_job.quality_problems(silver, 2)
    assert any("duplicate" in p for p in problems)
    assert any("quarantine" in p for p in problems)
    assert batch_job.quality_problems(silver.dropDuplicates(["event_id"]), 0) == []


def test_offset_report_finds_gaps_and_repeats(spark):
    df = spark.createDataFrame([(0, 0), (0, 1), (0, 1), (0, 3)], "partition int, offset long")
    row = verify.offset_report(df).first()
    assert (row.missing, row.duplicate) == (1, 1)


def test_stream_dedup_survives_restart(spark, tmp_path):
    """Real streaming run with file input and Parquet output (not Kafka or Delta)."""
    source, out, checkpoint = tmp_path / "in", tmp_path / "out", tmp_path / "cp"
    source.mkdir()

    def run_once():
        stream = spark.readStream.text(str(source)).withColumnRenamed("value", "raw_value")
        for name, kind in [("topic", "string"), ("partition", "int"), ("offset", "long"),
                           ("kafka_time", "timestamp"), ("ingested_at", "timestamp")]:
            from pyspark.sql import functions as F
            stream = stream.withColumn(name, F.lit(None).cast(kind))
        query = (t.deduplicate(t.to_silver(stream)).writeStream.format("parquet")
                 .option("checkpointLocation", str(checkpoint))
                 .trigger(availableNow=True).start(str(out)))
        query.awaitTermination()

    (source / "1.json").write_text(event("a", "2026-12-01T10:00:00Z") + "\n"
                                   + event("a", "2026-12-01T10:00:00Z") + "\n")
    run_once()
    # After a restart: one repeat of 'a' and one new event.
    (source / "2.json").write_text(event("a", "2026-12-01T10:00:00Z") + "\n"
                                   + event("b", "2026-12-01T10:00:05Z") + "\n")
    run_once()

    ids = sorted(r.event_id for r in spark.read.parquet(str(out)).collect())
    assert ids == ["a", "b"]
