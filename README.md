# PulseLake

[![ci](https://github.com/paulikarath/PulseLake---GitHub-Activity-Data-Platform/actions/workflows/ci.yml/badge.svg)](https://github.com/paulikarath/PulseLake---GitHub-Activity-Data-Platform/actions/workflows/ci.yml)

PulseLake is a small data platform I built to learn how data pipelines work end to end,
not just one piece at a time. It takes every public event on GitHub (pushes, stars, forks,
issues, pull requests), cleans it up, and loads it into a warehouse you can query. Alongside
that, it streams the same events through Kafka and flags activity that looks like bots or
spam as it happens.

The data comes from [GH Archive](https://www.gharchive.org/), which publishes one gzipped
JSON file for every hour of GitHub activity. It's real, it's messy, and the shape of each
event changes depending on its type, which made it a much better teacher than a clean CSV.

## How it fits together

```
GH Archive ──► Ingest ──► Bronze (MinIO) ──► PySpark ──► Silver (Parquet) ──► Checks + Load ──► PostgreSQL ─┐
     │                                                                                                      ├──► Dashboard
     └──► Replay producer ──► Kafka ──► Anomaly detector ──► MongoDB alerts ────────────────────────────────┘
```

There are two paths.

**The batch path** runs every hour in Airflow. It downloads the hour's file into a raw
"bronze" folder that never gets edited, then a PySpark job flattens the nested JSON,
fixes the types, removes duplicates, and writes clean Parquet files partitioned by date and
hour. Rows that are missing something important don't get dropped quietly; they go to a
quarantine folder so I can see what went wrong. After a few quality checks, the hour is
loaded into a PostgreSQL star schema, and the daily summary tables (repo activity, user
activity, trending repos) are rebuilt with SQL inside the database.

**The streaming path** replays those same files into Kafka as if they were a live feed.
A Python consumer watches for three patterns: a single account suddenly posting far more
than usual, a repo getting starred much faster than normal, and a swarm of brand-new
accounts all starring the same repo. Each alert lands in MongoDB, and the dashboard lets
you mark it as real or a false positive, so you can see how accurate each rule actually is.

A Streamlit dashboard sits on top of both and shows pipeline health, event volume,
trending repos, and open alerts.

## Running it locally

You'll need Docker (on Windows, Docker Desktop with WSL 2) and about 8 GB of free RAM.
If you're on Windows, run everything from inside WSL, in a folder like `~/pulselake`
rather than under `/mnt/c/`, so the shell scripts behave.

```bash
make env          # copies .env.example to .env (change the passwords in it)
make up           # builds the images and starts everything; the first build is slow
make bootstrap    # creates the storage bucket, Kafka topics and database tables
make health       # every service should say OK
```

If you don't have `make`, the same steps are `cp .env.example .env`,
`docker compose up -d --build`, `bash scripts/bootstrap.sh` and `bash scripts/healthcheck.sh`.

Once it's up:

| What | Where |
| --- | --- |
| Airflow | http://localhost:8080 (login is in your `.env`) |
| Dashboard | http://localhost:8501 |
| Warehouse | `localhost:5433` with any Postgres client |
| MongoDB | `localhost:27017` |

### Loading some data

Open Airflow and switch on the `gharchive_hourly` DAG. It processes the previous hour
every hour. To pull in history, backfill a range (the end date isn't included):

```bash
make backfill FROM=2025-01-15 TO=2025-01-16
```

That's 24 runs, one per hour. When they finish you can query the warehouse:

```sql
SELECT repo_name, stars
FROM warehouse.mart_repo_daily
WHERE date_key = 20250115
ORDER BY stars DESC
LIMIT 10;
```

Every step is safe to re-run. If you load the same hour twice you get the same result, not
double the rows, so retries and backfills don't need any cleanup.

There's also a small script that fetches each busy repo's language and license from the
GitHub API (`make metadata`). Adding a `GITHUB_TOKEN` to `.env` helps a lot, because the
API only allows 60 requests an hour without one.

### Trying the streaming side

The detector starts with everything else and waits for events. Replay an hour the batch
pipeline has already downloaded:

```bash
make replay DATE=2025-01-15 HOUR=14 SPEED=60   # one hour of events in about a minute
make logs                                       # alerts show up here as ALERT lines
```

Then open the Alerts tab in the dashboard.

## Tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt    # Spark needs Java 17 or newer on your PATH
pytest
```

The tests cover the Spark transform, the quality checks, the download step, the Kafka
producer and the anomaly rules. There's also an integration test for the warehouse load
that runs if you point `PULSELAKE_TEST_DSN` at a throwaway Postgres database; it drops and
recreates the schemas, so don't aim it at anything you care about. CI runs all of it on
every push.

## Things that went wrong along the way

A few bugs taught me more than the parts that worked first time:

- **Spark 4 is strict about casting.** It runs in ANSI mode, so one event with a garbage
  id made `cast()` throw and killed the whole hourly job. Switching to `try_cast` turns
  bad values into nulls, and those rows end up in quarantine instead.
- **Reading one partition loses its partition columns.** Pointing Spark straight at
  `.../event_date=2025-01-15/event_hour=14` drops `event_date` and `event_hour` from the
  result. The `basePath` option keeps them.
- **My first burst detector could never fire.** It updated each account's "normal" rate
  on every event, so a burst raised its own baseline while it was happening. Updating the
  baseline once per time window fixed it.
- **Overwriting by day wiped other hours.** Writing each hour into a day-level partition
  with overwrite mode replaced the other 23 hours. Partitioning by date and hour, with
  dynamic partition overwrite, means each run only replaces its own hour.

## Project layout

```
dags/                  the hourly Airflow DAG
pulselake/ingest/      downloading from GH Archive and the GitHub API
pulselake/transform/   the PySpark job (bronze to silver)
pulselake/load/        loading the warehouse and rebuilding the summary tables
pulselake/quality/     data quality checks
pulselake/stream/      Kafka producer, detection rules, and the consumer
sql/                   table definitions, load queries, summary tables
scripts/               setup, backfill, replay and health check scripts
dashboard/             the Streamlit app
tests/                 pytest suite and a small sample data file
docs/                  design notes, data dictionary, and a results log
```

## If something breaks

- **Ingest keeps retrying with `SourceNotReady`:** GH Archive publishes each hour a little
  after it ends. The retries handle it; older hours never hit this.
- **Spark runs out of memory:** lower `SPARK_DRIVER_MEMORY` in `.env` or give Docker more RAM.
- **Permission errors on `logs/`:** set `AIRFLOW_UID` in `.env` to the output of `id -u`,
  then restart.
- **MinIO image won't pull:** MinIO stopped publishing free official images in October 2025,
  so the compose file uses Chainguard's free build. Any S3-compatible store works.
- **No alerts from the detector:** replay a full busy hour. The thresholds are set for real
  traffic, not the tiny test file.

## What's next

Things I'd like to add: dbt for the summary tables, Iceberg tables on the lake, tracking
username changes over time (SCD Type 2), and running Spark on a real cluster instead of
local mode.

The data itself belongs to GH Archive; this repo only holds code, plus a small made-up
sample file for the tests.
