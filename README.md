Real-Time Wikimedia Edit Analytics Pipeline

A streaming data pipeline built with Kafka, Spark Structured Streaming, Delta Lake, Airflow and PostgreSQL. It reads live edit events from Wikimedia EventStreams and turns them into cleaned tables, per-minute counts and a dashboard.

Wikimedia SSE -> Python producer -> Kafka (3 partitions)
   -> Spark Structured Streaming -> Delta Lake: bronze -> silver (+ quarantine) -> gold per-minute
   -> Airflow daily: quality check -> PostgreSQL -> Streamlit dashboard
Layer	What it holds
Bronze	Raw messages, plus Kafka partition, offset and timestamp
Silver	Parsed, validated and de-duplicated events
Quarantine	Messages that failed parsing or validation, with a reason
Gold	Edits per minute by wiki and bot/human
Results

Measured on my own machine with spark/verify.py while streaming live data.

Measure	Result
Machine	Windows 11, AMD Ryzen 5 7235HS, 12 GB RAM, Docker Desktop with WSL 2
Run length	About 14.6 minutes
Events processed	25,385 raw events in bronze, 25,238 validated in silver
Average input rate	About 29 events/sec (the live stream's rate, not the pipeline's maximum)
Latency, Kafka to silver	Median about 15 to 18 s. 95th percentile about 20 s in a steady run and about 50 s in a run that included catching up after a restart. It includes the 10-second batch interval.
Missing offsets	0 in all 3 partitions
Duplicate offsets	0 in all 3 partitions
Duplicate event IDs in silver	0
Quarantined messages	0

Dashboard for the first day of data (a partial day): 15,592 edits and new pages, 47.0% from bots, 174 active wikis. The largest wikis were commonswiki and wikidatawiki.

Dashboard Airflow run Verification output

Restart test

[Fill in one of these after you run the test, and delete the other.]

Tested: I stopped Spark for [N] minutes and started it again. verify.py then showed [0] missing and [0] duplicate offsets, and [0] duplicate event IDs in silver.
Not yet tested: the pipeline resumes from Spark checkpoints, but I have not measured a restart yet.
Limits of these results
The run was short (about 15 minutes), so treat the numbers as a first measurement, not a benchmark.
The input rate is set by Wikimedia's live stream, so it says nothing about the highest rate the pipeline can handle.
Everything ran on one machine, with one Kafka broker and Spark in local mode.
Design decisions
Producer: at-least-once delivery. It saves its stream position only after Kafka confirms delivery, so a crash resends events rather than losing them.
Duplicates: removed in silver with a 10-minute watermark on event_id.
Bad data: messages that fail validation go to a quarantine table with a reason, so nothing is silently dropped.
Restart safety: Spark checkpoints record progress, and bronze keeps Kafka offsets, so gaps and repeats can be checked with spark/verify.py.
Reruns: the PostgreSQL load deletes and inserts in one transaction, so reruns never double count.
Versions: Spark 4.1.1 is pinned because delta-spark 4.3.1 accepts PySpark only up to 4.1.1.
Run it
Install Docker Desktop (on Windows, with WSL 2).
Copy .env.example to .env (Copy-Item .env.example .env in PowerShell) and put your own email or GitHub link in WIKI_USER_AGENT.
Start streaming: docker compose up --build. The first build takes several minutes.
Spark UI: http://localhost:4040. Wait a few minutes for data.
Start the serving services: docker compose --profile serving up --build -d postgres airflow dashboard
Airflow: http://localhost:8080. The admin password is printed in docker compose logs airflow. Unpause and trigger the wiki_daily DAG.
Dashboard: http://localhost:8501

Stop with docker compose stop -t 60 and start again with docker compose start. Do not use down -v, which deletes the saved data.

Check correctness
docker compose exec spark python spark/verify.py

It prints missing and duplicate offsets, row counts and latency.

Tests
pip install -r requirements.txt pytest
python -m pytest tests

They cover parsing, validation, summaries, quality checks, offset-gap detection and a streaming restart de-duplication test.

Known limits
Single Kafka broker and Spark in local mode: a learning setup, not production.
Late events beyond the 10-minute watermark are dropped from the per-minute gold table.
The per-minute table only includes minutes older than the watermark delay, so a short run shows only a few minutes.
Airflow standalone mode and the plain-text local password are for local use only.
Parts of this code were written with AI assistance. I ran, tested and measured the pipeline myself.
