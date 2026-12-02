# Real-Time Wikimedia Edit Analytics Pipeline

A streaming data pipeline built with **Apache Kafka, Spark Structured Streaming, Delta Lake, Airflow, PostgreSQL and Streamlit**.
It reads live edit events from [Wikimedia EventStreams](https://stream.wikimedia.org/v2/stream/recentchange),
cleans them in layers, and serves per-wiki and per-minute statistics on a dashboard.

![Dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    W["Wikimedia EventStreams<br/>(live SSE feed)"] --> P["Python producer<br/>at-least-once, saves position"]
    P --> K[("Kafka topic<br/>wiki.recentchange<br/>3 partitions")]

    subgraph S["Spark Structured Streaming"]
        direction TB
        B["Bronze<br/>raw + Kafka offsets"] --> V{"Valid?"}
        V -- yes --> SV["Silver<br/>parsed + de-duplicated"]
        V -- no --> Q["Quarantine<br/>with error reason"]
        SV --> G["Gold<br/>edits per minute"]
    end

    K --> B
    SV --> A
    G --> A

    subgraph A["Airflow DAG: wiki_daily"]
        direction TB
        C["quality_check"] --> L["load_postgres"]
    end

    L --> PG[("PostgreSQL")]
    PG --> D["Streamlit dashboard"]
```

Bronze, silver, quarantine and gold are Delta Lake tables stored in a shared Docker volume.

### Data flow

| Step | Component | What happens |
|---|---|---|
| 1 | Producer | Reads the live event stream and publishes each event to Kafka. Skips Wikimedia's artificial "canary" events. The message key is the wiki and page title, so edits to one page stay in order. |
| 2 | Kafka | Stores events in 3 partitions with 24-hour retention. |
| 3 | Bronze | Spark saves each message exactly as received, with its Kafka partition, offset and timestamp. |
| 4 | Silver | Parses the JSON, checks required fields, removes duplicate `event_id`s within a 10-minute watermark. |
| 5 | Quarantine | Messages that fail parsing or validation are kept with an error reason, never dropped silently. |
| 6 | Gold | Counts edits per minute by wiki and bot/human. |
| 7 | Airflow | Runs daily. First checks quality (nulls, duplicates, quarantine ratio), then loads summaries into PostgreSQL. |
| 8 | Dashboard | Streamlit reads PostgreSQL and shows the charts. |

### Technology choices

| Tool | Why it is used |
|---|---|
| Kafka | Buffers the stream, so the producer and Spark can fail and restart independently. Offsets make it possible to check for lost or repeated data. |
| Spark Structured Streaming | Handles event-time windows, watermarks and checkpointed restarts. |
| Delta Lake | Gives transactional tables on files, so a crash never leaves a half-written table. |
| Airflow | Schedules the daily job, with retries and a quality gate before loading. |
| PostgreSQL | Small, fast serving tables for the dashboard. |

### Data model (PostgreSQL)

| Table | Columns | Primary key |
|---|---|---|
| `daily_wiki_summary` | event_date, wiki, edits, bot_edits, unique_users, net_bytes | (event_date, wiki) |
| `edits_per_minute` | minute_start, wiki, is_bot, edits | (minute_start, wiki, is_bot) |

## Results

Measured on my own machine with `spark/verify.py` while streaming live data.

| Measure | Result |
|---|---|
| Machine | Windows 11, AMD Ryzen 5 7235HS, 12 GB RAM, Docker Desktop with WSL 2 |
| Run length | About 14.6 minutes |
| Events processed | 25,385 raw events in bronze, 25,238 validated in silver |
| Average input rate | About 29 events/sec (the live stream's rate, not the pipeline's maximum) |
| Latency, Kafka to silver | Median about 15 to 18 s. 95th percentile about 20 s in a steady run and about 50 s in a run that included catching up after a restart. Includes the 10-second batch interval. |
| Missing offsets | 0 in all 3 partitions |
| Duplicate offsets | 0 in all 3 partitions |
| Duplicate event IDs in silver | 0 |
| Quarantined messages | 0 |

Dashboard for the first day of data (a partial day): 15,592 edits and new pages, 47.0% from bots, 174 active wikis.
The largest wikis were `commonswiki` and `wikidatawiki`.

| Airflow run | Verification output |
|---|---|
| ![Airflow run](docs/airflow-run.png) | ![Verification output](docs/verify-output.png) |

### Restart test

Not yet tested: the pipeline resumes from Spark checkpoints, but I have not measured a restart yet.

<!-- After you run the test, replace the line above with:
Tested: I stopped Spark for N minutes and started it again. verify.py then showed 0 missing and 0 duplicate offsets, and 0 duplicate event IDs in silver. (Use your real values.) -->

### Limits of these results
- The run was short (about 15 minutes), so treat the numbers as a first measurement, not a benchmark.
- The input rate is set by Wikimedia's live stream, so it says nothing about the highest rate the pipeline can handle.
- Everything ran on one machine, with one Kafka broker and Spark in local mode.

## Design decisions
- **Producer:** at-least-once delivery. It saves its stream position only after Kafka confirms delivery, so a crash resends events rather than losing them.
- **Duplicates:** removed in silver with a 10-minute watermark on `event_id`.
- **Bad data:** messages that fail validation go to a quarantine table with a reason, so nothing is silently dropped.
- **Restart safety:** Spark checkpoints record progress, and bronze keeps Kafka offsets, so gaps and repeats can be checked with `spark/verify.py`.
- **Reruns:** the PostgreSQL load deletes and inserts in one transaction, so reruns never double count.
- **Versions:** Spark 4.1.1 is pinned because delta-spark 4.3.1 accepts PySpark only up to 4.1.1.

## Project structure

```
wiki-pipeline/
├── producer/producer.py      Wikimedia stream -> Kafka
├── spark/
│   ├── common.py             Spark session and table paths
│   ├── transforms.py         Parsing, validation, de-duplication, summaries
│   ├── stream_job.py         Kafka -> bronze -> silver -> gold
│   ├── batch_job.py          Quality check and PostgreSQL load (run by Airflow)
│   └── verify.py             Checks for lost or duplicate records, latency
├── dags/wiki_daily.py        Airflow DAG
├── dashboard/app.py          Streamlit dashboard
├── sql/schema.sql            PostgreSQL tables
├── tests/                    Unit and streaming restart tests
├── sample/events.jsonl       Sample events, including bad ones
├── docker-compose.yml
├── Dockerfile
├── Dockerfile.airflow
├── requirements.txt
└── .env.example
```

## Run it

1. Install Docker Desktop (on Windows, with WSL 2).
2. Copy `.env.example` to `.env` (`Copy-Item .env.example .env` in PowerShell) and put your own email or GitHub link in `WIKI_USER_AGENT`.
3. Start streaming (the first build takes several minutes):
   ```
   docker compose up --build
   ```
4. Open the Spark UI at http://localhost:4040 and wait a few minutes for data.
5. Start the serving services:
   ```
   docker compose --profile serving up --build -d postgres airflow dashboard
   ```
6. Open Airflow at http://localhost:8080. The admin password is printed in `docker compose logs airflow`. Unpause and trigger the `wiki_daily` DAG.
7. Open the dashboard at http://localhost:8501.

Stop with `docker compose stop -t 60` and start again with `docker compose start`.
Do not use `down -v`, which deletes the saved data.

## Check correctness

```
docker compose exec spark python spark/verify.py
```

It prints missing and duplicate offsets, row counts and latency.

## Tests

```
pip install -r requirements.txt pytest
python -m pytest tests
```

They cover parsing, validation, summaries, quality checks, offset-gap detection and a streaming restart de-duplication test.

## Known limits

- Single Kafka broker and Spark in local mode: a learning setup, not production.
- Late events beyond the 10-minute watermark are dropped from the per-minute gold table.
- The per-minute table only includes minutes older than the watermark delay, so a short run shows only a few minutes.
- Airflow `standalone` mode and the plain-text local password are for local use only.
- Parts of this code were written with AI assistance. I ran, tested and measured the pipeline myself.
