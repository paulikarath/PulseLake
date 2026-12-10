# Performance and results log

Fill this in from your own runs. These are the numbers that go on the resume, so
record how each was measured.

## Volume

| Metric | Value | How measured |
| --- | --- | --- |
| Hours backfilled | | `SELECT COUNT(*) FROM warehouse.mart_pipeline_runs WHERE status <> 'failed'` |
| Events in warehouse | | `SELECT COUNT(*) FROM warehouse.fact_events` |
| Bronze size | | MinIO bucket size of `bronze/` |
| Silver size | | MinIO bucket size of `silver/` |
| JSON to Parquet ratio | | bronze size / silver size |

## Pipeline run time

```sql
SELECT PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY duration_s) AS p50_s,
       PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_s) AS p95_s
FROM warehouse.mart_pipeline_runs WHERE status <> 'failed';
```

| p50 (s) | p95 (s) | Notes |
| --- | --- | --- |
| | | |

## Query tuning

For each query: run `EXPLAIN (ANALYZE, BUFFERS)`, change one thing, run it again.

| Query | Before (ms) | Change | After (ms) |
| --- | --- | --- | --- |
| Top repos by distinct contributors, 30 days | | | |
| | | | |

## Data quality

| Metric | Value |
| --- | --- |
| Average quarantine rate | |
| Hours with a warning | |
| Hours blocked by a check | |

## Anomaly detection

Label at least 50 alerts in the dashboard (reviewed = real, false positive = not).

| Rule | Alerts labelled | Real | False positive | Precision |
| --- | --- | --- | --- | --- |
| actor_burst | | | | |
| star_burst | | | | |
| fresh_account_swarm | | | | |
