# Architecture

The README shows the data flow. This page records the main design decisions and why each was made.

| Decision | Choice | Why |
| --- | --- | --- |
| Lake layout | Bronze / silver / gold (medallion) | Raw data kept for replay and audit; each layer has one job |
| File format | Parquet, partitioned by source date and hour | Columnar and compressed; one run rewrites exactly one partition |
| Idempotency | Skip existing bronze, dynamic partition overwrite, `ON CONFLICT` facts | Retries and backfills never duplicate data |
| Transform engine | PySpark, local mode | Real Spark API without running a cluster; same code runs on EMR |
| Load | COPY into staging, then SQL upserts in one transaction | Fast bulk load; a failed hour leaves the warehouse unchanged |
| Modelling | Kimball star schema, monthly range partitions | Simple joins for analysts; partition pruning on date |
| Marts | ELT in PostgreSQL | Data already modelled there; SQL is readable by analysts |
| Orchestration | Airflow 3 TaskFlow, hourly, retries with backoff | Handles late source files and backfills |
| Streaming | Kafka keyed by repo, consumer group, manual commits | Per-repo ordering; at-least-once delivery |
| Alert storage | MongoDB upserts keyed by (rule, entity, window) | Flexible documents; replays don't duplicate alerts |
| Quality | Block vs warn checks, quarantine, reconciliation | Bad data stops early; every result is logged |

## Known limits

- An event that GH Archive repeats across a day boundary is stored once per day (key is event_id + date).
- Detector state lives in memory; restarting it resets baselines (alerts in MongoDB are kept).
- Spark runs in local mode inside the Airflow scheduler container; a cluster is a stretch goal.
