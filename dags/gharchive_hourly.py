"""PulseLake hourly batch pipeline (Airflow 3, TaskFlow API).

ingest -> transform -> silver checks -> load + marts -> load checks + run log

Every task is idempotent, so retries and backfills are safe:
  airflow backfill create --dag-id gharchive_hourly --from-date 2025-01-01 --to-date 2025-01-02
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task

default_args = {
    "owner": "pulselake",
    "retries": 6,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(hours=1),
}


def _interval_start() -> datetime:
    """Start of the hour this run processes, in UTC."""
    return get_current_context()["data_interval_start"].astimezone(timezone.utc)


@dag(
    dag_id="gharchive_hourly",
    schedule="@hourly",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=2,          # Spark in local mode: keep concurrency low
    default_args=default_args,
    tags=["pulselake", "batch"],
    doc_md=__doc__,
)
def gharchive_hourly():

    @task
    def ingest() -> dict:
        from pulselake.ingest.download import download_hour
        ts = _interval_start()
        result = download_hour(ts)
        return {"date": f"{ts:%Y-%m-%d}", "hour": ts.hour, "started_at": datetime.now(timezone.utc).isoformat(),
                "bronze_bytes": result["bytes"]}

    @task
    def transform(meta: dict) -> dict:
        from pulselake.transform.silver import build_spark, run
        spark = build_spark()
        try:
            stats = run(spark, meta["date"], meta["hour"])
        finally:
            spark.stop()
        return {**meta, **stats}

    @task
    def silver_checks(stats: dict) -> dict:
        from pulselake.quality.checks import run_silver_checks
        stats["status"] = run_silver_checks(stats)   # raises QualityError on a blocking failure
        return stats

    @task
    def load(stats: dict) -> dict:
        from pulselake.load.warehouse import load_hour
        from pulselake.transform.silver import build_spark
        spark = build_spark("pulselake-load")
        try:
            result = load_hour(spark, stats["date"], stats["hour"])
        finally:
            spark.stop()
        return {**stats, **result}

    @task
    def load_checks_and_log(stats: dict) -> None:
        from pulselake.load.warehouse import log_run
        from pulselake.quality.checks import QualityError, run_load_checks
        ctx = get_current_context()
        status, notes = stats.get("status", "success"), ""
        try:
            if run_load_checks(stats) == "warning":
                status = "warning"
        except QualityError as err:
            status, notes = "failed", str(err)
            raise
        finally:
            log_run(ctx["run_id"], stats["date"], stats["hour"],
                    datetime.fromisoformat(stats["started_at"]), stats, status, notes)

    load_checks_and_log(load(silver_checks(transform(ingest()))))


gharchive_hourly()
