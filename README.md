# Real-Time Wikimedia Edit Analytics Pipeline

A streaming data pipeline built with Kafka, Spark Structured Streaming, Delta Lake, Airflow and PostgreSQL.
It reads live edit events from [Wikimedia EventStreams](https://stream.wikimedia.org/v2/stream/recentchange).

```
Wikimedia SSE -> Python producer -> Kafka (3 partitions)
   -> Spark Structured Streaming -> Delta Lake: bronze -> silver (+ quarantine) -> gold per-minute
   -> Airflow daily: quality check -> PostgreSQL -> Streamlit dashboard
```

| Layer | What it holds |
|---|---|
| Bronze | Raw messages plus Kafka partition, offset and time |
| Silver | Parsed, validated and de-duplicated events |
| Quarantine | Messages that failed parsing or validation, with a reason |
| Gold | Edits per minute by wiki and bot/human |

## Design decisions
- **Producer:** at-least-once delivery. It saves its stream position only after Kafka confirms delivery, so a crash resends events rather than losing them.
- **Duplicates:** removed in silver with a 10-minute watermark on `event_id`.
- **Restart safety:** Spark checkpoints record progress, and bronze keeps Kafka offsets so gaps and repeats can be checked (`spark/verify.py`).
- **Reruns:** the PostgreSQL load deletes and inserts in one transaction, so reruns never double count.
- **Versions:** Spark 4.1.1 is pinned because delta-spark 4.3.1 accepts PySpark up to 4.1.1 only.

## Run it
1. Install Docker (Docker Desktop on Windows/Mac; WSL2 on Windows).
2. `cp .env.example .env`, then put your own email or GitHub URL in `WIKI_USER_AGENT`.
3. Start streaming: `docker compose up --build`
4. Open the Spark UI at http://localhost:4040. Wait a few minutes for data.
5. Start the serving part: `docker compose --profile serving up --build -d`
6. Airflow at http://localhost:8080 (the login password is printed in `docker compose logs airflow`). Trigger the `wiki_daily` DAG.
7. Dashboard at http://localhost:8501

## Tests
```
pip install -r requirements.txt pytest
python -m pytest tests
```
These cover parsing, validation, summaries, quality checks, offset-gap detection and a streaming restart de-duplication test.

## Checking correctness and measuring performance
With the stack running for a while: `docker compose exec spark python spark/verify.py`
It prints missing/duplicate offsets, row counts and latency. Record your own numbers here:

| Measure | My result |
|---|---|
| Machine | |
| Events processed | |
| Average events/sec | |
| p50 / p95 latency | |
| Missing / duplicate after restart | |

## Restart test
1. Run `docker compose stop spark`, wait 2 minutes, then `docker compose start spark`.
2. Run `verify.py` and note the result.

## Known limits
- Single Kafka broker and Spark in local mode: a learning setup, not production.
- Late events beyond the 10-minute watermark are dropped from gold.
- Airflow `standalone` mode and plain-text passwords are for local use only.
- Parts of this code were written with AI assistance and then tested by me.
