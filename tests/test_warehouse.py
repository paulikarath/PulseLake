"""Integration test: silver -> PostgreSQL star schema -> marts.

Needs a throwaway PostgreSQL database. Point PULSELAKE_TEST_DSN at it, e.g. against the
Compose warehouse:  PULSELAKE_TEST_DSN="host=localhost port=5433 dbname=warehouse_test user=... password=..."
The test DROPS and recreates the warehouse and staging schemas in that database.
"""
import os

import pytest

from pulselake.transform.silver import read_silver_hour, run

DSN = os.environ.get("PULSELAKE_TEST_DSN")
pytestmark = [pytest.mark.integration,
              pytest.mark.skipif(not DSN, reason="set PULSELAKE_TEST_DSN to run")]
DATE, HOUR = "2025-01-15", 14


@pytest.fixture
def conn():
    from pulselake.load.warehouse import apply_ddl, connect
    with connect(DSN) as c:
        c.execute("DROP SCHEMA IF EXISTS warehouse CASCADE; DROP SCHEMA IF EXISTS staging CASCADE;")
        apply_ddl(c)
        c.commit()
        yield c


def load_once(spark, lake, conn):
    from pulselake.load.warehouse import copy_to_staging, load_staged, refresh_marts, spark_rows
    run(spark, DATE, HOUR, lake["bronze"], lake["silver"], lake["quarantine"])
    df = read_silver_hour(spark, DATE, HOUR, lake["silver"])
    staged = copy_to_staging(conn, spark_rows(df))
    present = load_staged(conn, DATE, HOUR)
    refresh_marts(conn, DATE)
    conn.commit()
    return staged, present


def test_load_reconciles_and_is_idempotent(spark, lake, conn):
    staged, present = load_once(spark, lake, conn)
    assert staged == present == 40
    staged, present = load_once(spark, lake, conn)          # re-run the same hour
    assert present == 40
    facts = conn.execute("SELECT COUNT(*) FROM warehouse.fact_events").fetchone()[0]
    assert facts == 40


def test_dimensions_and_marts(spark, lake, conn):
    load_once(spark, lake, conn)
    q = lambda sql: conn.execute(sql).fetchone()[0]  # noqa: E731
    assert q("SELECT COUNT(*) FROM warehouse.dim_actor") == 12
    assert q("SELECT COUNT(*) FROM warehouse.dim_repo") == 5
    assert q("SELECT COUNT(*) FROM warehouse.dim_actor WHERE is_bot") == 1
    assert q("SELECT SUM(stars) FROM warehouse.mart_repo_daily WHERE date_key = 20250115") == 7
    assert q("SELECT COUNT(*) FROM warehouse.mart_actor_daily WHERE date_key = 20250115") == 12
    assert q("SELECT COUNT(*) FROM warehouse.mart_trending_repos WHERE date_key = 20250115") > 0
    # facts landed in the January 2025 partition, not the default one
    assert q("SELECT COUNT(*) FROM warehouse.fact_events_2025_01") == 40
