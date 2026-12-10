"""Phase 3: silver -> PostgreSQL star schema, then ELT for the gold marts.

Steps for one hour:
  1. TRUNCATE staging.events_hour and COPY the hour's silver rows into it.
  2. Upsert dimensions (sql/load/010_upsert_dims.sql).
  3. Insert facts, skipping existing ones (sql/load/020_insert_facts.sql).
  4. Rebuild that day's marts (sql/marts/*.sql) inside the database.
All of it runs in one transaction, so a failure leaves the warehouse unchanged.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import psycopg

from pulselake import config

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"
STAGING_COLUMNS = ["event_id", "event_type", "actor_id", "actor_login", "repo_id",
                   "repo_name", "created_at", "action", "commit_count", "is_bot",
                   "event_date", "event_hour"]


def connect(dsn: str | None = None) -> psycopg.Connection:
    return psycopg.connect(dsn or config.warehouse_dsn())


def _sql_files(folder: str) -> list[Path]:
    return sorted((SQL_DIR / folder).glob("*.sql"))


def apply_ddl(conn: psycopg.Connection) -> None:
    """Create or update every warehouse object. Idempotent."""
    for path in _sql_files("ddl"):
        log.info("applying %s", path.name)
        conn.execute(path.read_text())  # no params: simple protocol, multi-statement OK


def copy_to_staging(conn: psycopg.Connection, rows: Iterable[tuple]) -> int:
    conn.execute("TRUNCATE staging.events_hour")
    n = 0
    with conn.cursor().copy(
            f"COPY staging.events_hour ({', '.join(STAGING_COLUMNS)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
            n += 1
    return n


def load_staged(conn: psycopg.Connection, date: str, hour: int) -> int:
    """Upsert dims and insert facts from staging.

    Returns how many staged rows are now present in fact_events. That is the number
    reconciliation compares with silver (an event that GH Archive repeated in an
    earlier hour is already present, so it still counts).
    """
    for path in _sql_files("load"):
        conn.execute(path.read_text())
    return conn.execute("""
        SELECT COUNT(*) FROM staging.events_hour s
        WHERE EXISTS (SELECT 1 FROM warehouse.fact_events f
                      WHERE f.event_id = s.event_id
                        AND f.date_key = TO_CHAR(s.event_date, 'YYYYMMDD')::INT)
        """).fetchone()[0]


def refresh_marts(conn: psycopg.Connection, date: str) -> None:
    date_key = int(date.replace("-", ""))
    cur = psycopg.ClientCursor(conn)  # client-side binding allows multi-statement files
    for path in _sql_files("marts"):
        log.info("refreshing %s for %s", path.stem, date_key)
        cur.execute(path.read_text(), {"date_key": date_key})


def spark_rows(df) -> Iterable[tuple]:
    """Stream a Spark DataFrame to the driver one partition at a time."""
    for r in df.select(*STAGING_COLUMNS).toLocalIterator():
        yield tuple(r)


def load_hour(spark, date: str, hour: int, dsn: str | None = None,
              silver_root: str | None = None) -> dict:
    from pulselake.transform.silver import read_silver_hour

    df = read_silver_hour(spark, date, hour, silver_root)
    with connect(dsn) as conn:  # one transaction: commits on success, rolls back on error
        staged = copy_to_staging(conn, spark_rows(df))
        facts = load_staged(conn, date, hour)
        refresh_marts(conn, date)
    log.info("hour %s %s: staged %d rows, %d facts present", date, hour, staged, facts)
    return {"rows_staged": staged, "facts_present": facts}


def log_run(run_id: str, date: str, hour: int, started_at: datetime, stats: dict,
            status: str, notes: str = "", dsn: str | None = None) -> None:
    rows_in = stats.get("rows_in") or 0
    rate = (stats.get("rows_bad", 0) / rows_in) if rows_in else None
    with connect(dsn) as conn:
        conn.execute("""
            INSERT INTO warehouse.mart_pipeline_runs
                (run_id, event_date, event_hour, started_at, finished_at, bronze_bytes,
                 rows_in, rows_good, rows_bad, rows_duplicate, facts_inserted,
                 quarantine_rate, status, notes)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id) DO UPDATE SET
                finished_at = EXCLUDED.finished_at, rows_in = EXCLUDED.rows_in,
                rows_good = EXCLUDED.rows_good, rows_bad = EXCLUDED.rows_bad,
                rows_duplicate = EXCLUDED.rows_duplicate,
                facts_inserted = EXCLUDED.facts_inserted,
                quarantine_rate = EXCLUDED.quarantine_rate,
                status = EXCLUDED.status, notes = EXCLUDED.notes""",
            (run_id, date, hour, started_at, datetime.now(timezone.utc),
             stats.get("bronze_bytes"), stats.get("rows_in"), stats.get("rows_good"),
             stats.get("rows_bad"), stats.get("rows_duplicate"), stats.get("facts_present"),
             rate, status, notes))


if __name__ == "__main__":  # python -m pulselake.load.warehouse --ddl
    import sys
    logging.basicConfig(level=logging.INFO)
    if "--ddl" in sys.argv:
        with connect() as c:
            apply_ddl(c)
        print("DDL applied")
