# PulseLake: GitHub Activity Data Platform

[![ci](https://github.com/paulikarath/pulselake/actions/workflows/ci.yml/badge.svg)](https://github.com/paulikarath/pulselake/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

[![ci](https://github.com/paulikarath/PulseLake/actions/workflows/ci.yml/badge.svg)](https://github.com/paulikarath/PulseLake/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-4-orange)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3-017CEE)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4-black)
![License](https://img.shields.io/badge/license-MIT-green)

An end-to-end data engineering project on real public data. PulseLake ingests every
public GitHub event from [GH Archive](https://www.gharchive.org/) and runs two paths:

- **Batch (hourly, Airflow + PySpark):** raw JSON lands in a bronze layer, is cleaned
  into partitioned Parquet (silver), checked for quality, and loaded into a PostgreSQL
  star schema with gold marts for analysts.
- **Streaming (Kafka):** events are replayed into Kafka, where a detector flags bot and
  spam bursts in near real time and stores alerts in MongoDB.

A Streamlit dashboard shows pipeline health, event volume, trending repos and open alerts.

```mermaid
flowchart LR
    GH[GH Archive<br/>hourly .json.gz] --> ING[Ingest]
    subgraph Batch["Batch · Airflow, hourly"]
        ING --> BR[(Bronze<br/>MinIO)] --> SP[PySpark<br/>transform] --> SI[(Silver<br/>Parquet)] --> QL[Quality checks<br/>+ load] --> WH[(PostgreSQL<br/>star schema + marts)]
    end
    GH --> PR[Replay producer]
    subgraph Stream["Streaming · Kafka"]
        PR --> KF[[Kafka<br/>github.events]] --> DT[Anomaly detector] --> MG[(MongoDB<br/>alerts)]
    end
    WH --> DB[Streamlit dashboard]
    MG --> DB
```

| Area | Tools |
| --- | --- |
| Language | Python 3.12, SQL, Bash |
| Orchestration | Apache Airflow 3 (TaskFlow API, LocalExecutor) |
| Processing | Apache Spark 4 (PySpark, local mode) |
| Streaming | Apache Kafka 4 (KRaft, no ZooKeeper) |
| Storage | MinIO (S3-compatible) + Parquet, PostgreSQL 16, MongoDB 7 |
| Quality and tests | Custom checks, pytest, GitHub Actions |
| Packaging | Docker Compose |

## Requirements

- Docker Desktop (Windows: with the **WSL 2** backend) or Docker Engine + Compose v2
- About **8 GB of RAM** free for Docker and 10 GB of disk
- On Windows, run every command below **inside WSL 2** (Ubuntu), from a folder in the
  Linux file system (for example `~/pulselake`, not `/mnt/c/...`). Bash scripts and
  file permissions then behave as on Linux.

## Quick start

```bash
make env            # creates .env from .env.example; now edit the passwords in .env
make up             # builds images and starts every service (first build takes a while)
make bootstrap      # creates the lake bucket, Kafka topics and warehouse schema
make health         # every service should say OK
```

Without `make`: `cp .env.example .env`, `docker compose up -d --build`,
`bash scripts/bootstrap.sh`, `bash scripts/healthcheck.sh`.

| Service | URL | Login |
| --- | --- | --- |
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Dashboard | http://localhost:8501 | none |
| MinIO API | http://localhost:9000 | `MINIO_USER` / `MINIO_PASSWORD` |
| Warehouse | `localhost:5433` (psql, DBeaver, ...) | `WH_USER` / `WH_PASSWORD` |
| MongoDB | `localhost:27017` | `MONGO_USER` / `MONGO_PASSWORD` |
| Kafka (from your laptop) | `localhost:29092` | none |

## Run the batch pipeline

1. Open Airflow, unpause **gharchive_hourly**. It runs every hour for the previous hour.
2. To load history, backfill a range (TO is exclusive):
   ```bash
   make backfill FROM=2025-01-15 TO=2025-01-16     # 24 hourly runs
   ```
3. Watch runs in Airflow, then query the warehouse:
   ```bash
   docker compose exec warehouse psql -U pulselake -d warehouse
   ```
   ```sql
   SELECT repo_name, stars FROM warehouse.mart_repo_daily
   WHERE date_key = 20250115 ORDER BY stars DESC LIMIT 10;
   ```
4. Optional: fetch language and license for the most active repos (second data source):
   ```bash
   make metadata        # set GITHUB_TOKEN in .env first for a higher API rate limit
   ```

Each run: **ingest** (download to bronze, skipped if already there) → **transform**
(PySpark: flatten, type, dedupe, quarantine bad rows) → **silver_checks** → **load**
(staging COPY, dimension upserts, fact inserts, mart rebuild, all in one transaction) →
**load_checks_and_log** (silver vs warehouse reconciliation, row in `mart_pipeline_runs`).
Re-running any hour gives the same result.

## Run the streaming path

The `detector` service starts with the stack and waits for events. Replay an hour
that the batch pipeline has already ingested:

```bash
make replay DATE=2025-01-15 HOUR=14 SPEED=60     # one hour of events in one minute
make logs                                         # watch ALERT lines from the detector
```

Alerts appear in the dashboard's **Alerts** tab, where you can mark each one
reviewed or false positive. The dashboard then computes precision per rule.

To try it without any download, replay the test fixture:
`docker compose run --rm app python -m pulselake.stream.producer --file tests/fixtures/sample_events.json.gz --speed 0`

## Tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt          # needs Java 17+ on your PATH for Spark
pytest                                        # unit tests: transform, rules, quality, ingest, stream
```

The warehouse integration test runs when `PULSELAKE_TEST_DSN` points at a **throwaway**
PostgreSQL database (it drops and recreates the schemas):

```bash
docker compose exec warehouse createdb -U pulselake warehouse_test
PULSELAKE_TEST_DSN="host=localhost port=5433 dbname=warehouse_test user=pulselake password=<WH_PASSWORD>" pytest tests/test_warehouse.py
```

The DAG test runs inside the Airflow image (it is skipped where Airflow isn't installed):

```bash
docker compose exec airflow-scheduler python -m pytest -q /opt/pulselake/tests/test_dag.py
```

## Repository layout

```
dags/gharchive_hourly.py      Airflow DAG (hourly batch)
pulselake/
  config.py                   all settings, from environment variables
  bootstrap.py                bucket, topics, schema (idempotent)
  ingest/download.py          GH Archive -> bronze
  ingest/repo_metadata.py     GitHub API -> reference CSV + warehouse
  transform/silver.py         PySpark bronze -> silver
  load/warehouse.py           silver -> star schema -> marts
  quality/checks.py           data quality rules
  stream/producer.py          replay into Kafka
  stream/rules.py             anomaly rules (actor burst, star burst, fresh-account swarm)
  stream/detector.py          Kafka consumer -> MongoDB alerts
sql/ddl, sql/load, sql/marts  warehouse schema, load SQL, ELT marts
scripts/                      bootstrap, backfill, replay, healthcheck, partitions
dashboard/app.py              Streamlit dashboard
tests/                        pytest suite + fixture generator
docs/                         architecture, data dictionary, performance log
```

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `ingest` retries with `SourceNotReady` | GH Archive publishes each hour shortly after it ends. Retries handle it; old hours never hit this. |
| Spark task killed / out of memory | Lower `SPARK_DRIVER_MEMORY` in `.env`, give Docker more RAM, or keep `max_active_runs=2`. |
| `ClassNotFoundException: S3AFileSystem` | The hadoop-aws JAR did not download at build time. Rebuild: `docker compose build --no-cache airflow-init`. |
| Permission errors on `logs/` | Set `AIRFLOW_UID` in `.env` to the output of `id -u`, then `make down && make up`. |
| MinIO image won't pull | MinIO stopped publishing free official images in October 2025; the Compose file uses Chainguard's free build. Any S3-compatible image works if you keep the env vars. |
| Detector shows no alerts | Replay at least one full busy hour; thresholds in `pulselake/stream/rules.py` are tuned for real traffic, not the tiny fixture. |

## What to measure for your resume

Record these in `docs/performance.md` as you run the project; only use numbers you measured.
Events processed, hours backfilled, raw vs Parquet size, median and p95 run time
(`mart_pipeline_runs`), a query you sped up with `EXPLAIN ANALYZE`, quarantine rate, and
alert precision from your labelled alerts.

## License

MIT. See [LICENSE](LICENSE). GH Archive data is published by [gharchive.org](https://www.gharchive.org/); GitHub event content belongs to its authors.

## Data source and license

Event data comes from [GH Archive](https://www.gharchive.org/), a public record of
GitHub's public event stream. This repository holds code only; no GitHub data is
committed apart from a small synthetic test fixture.

Code is released under the [MIT License](LICENSE).
