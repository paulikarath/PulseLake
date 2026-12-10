# Data dictionary

## Lake (MinIO / S3, bucket `pulselake`)

| Layer | Path | Format | Notes |
| --- | --- | --- | --- |
| Bronze | `bronze/date=YYYY-MM-DD/hour=H/events.json.gz` | GH Archive gzipped JSON lines | Exactly as downloaded. Never modified. |
| Silver | `silver/events/event_date=YYYY-MM-DD/event_hour=H/*.parquet` | Parquet | One partition per source hour. |
| Quarantine | `quarantine/date=YYYY-MM-DD/hour=H/*.parquet` | Parquet | Rows missing or with malformed required fields. |

### Silver columns

| Column | Type | Source | Notes |
| --- | --- | --- | --- |
| event_id | bigint | `id` | GitHub event id; null if malformed (row quarantined) |
| event_type | string | `type` | e.g. PushEvent, WatchEvent |
| actor_id | bigint | `actor.id` | |
| actor_login | string | `actor.login` | |
| repo_id | bigint | `repo.id` | |
| repo_name | string | `repo.name` | `owner/name` |
| created_at | timestamp (UTC) | `created_at` | |
| action | string | `payload.action` | opened, closed, started, created, ... |
| commit_count | int | `payload.size` | PushEvent only |
| is_bot | boolean | derived | login ends with `[bot]` |
| event_date, event_hour | date, int | file name | partition columns |

## Warehouse (PostgreSQL, schema `warehouse`)

| Table | Grain | Key | Notes |
| --- | --- | --- | --- |
| dim_date | day | date_key (YYYYMMDD) | Pre-filled 2015-2030 |
| dim_actor | GitHub user | actor_key; natural key actor_id | SCD Type 1 on login |
| dim_repo | repository | repo_key; natural key repo_id | language, license from ref_repo_metadata |
| dim_event_type | event type | event_type_key | category: code, social, issues, docs, other |
| fact_events | one event | (event_id, date_key) | Range-partitioned by month on date_key |
| ref_repo_metadata | repository | repo_id | Reference data from the GitHub REST API |
| mart_repo_daily | repo × day | (date_key, repo_key) | stars, forks, pushes, commits, issues, PRs, contributors |
| mart_actor_daily | actor × day | (date_key, actor_key) | events, repos touched, pushes, stars given, comments |
| mart_trending_repos | day × rank | (date_key, rank) | top 100 by stars today minus 7-day average |
| mart_pipeline_runs | pipeline run | run_id | rows in/good/bad/duplicate, facts, quarantine rate, status, duration |

`staging.events_hour` holds one hour of silver rows during a load and is truncated on every run.

## MongoDB (database `pulselake`)

| Collection | Document | Indexes |
| --- | --- | --- |
| anomaly_alerts | rule, entity_type, entity_id, entity_name, count, z_score / baseline, window_seconds, window_end, bucket, status (open, reviewed, false_positive), sample_event_id | unique (rule, entity_id, bucket); (status, window_end) |
| raw_events | full GitHub event as received, `_id` = event id, `ingested_at` | TTL on ingested_at (30 days) |

## Kafka

| Topic | Partitions | Key | Value |
| --- | --- | --- | --- |
| github.events | 6 | repo name | one GitHub event, JSON |
| github.events.dlq | 1 | none | messages that could not be parsed |
