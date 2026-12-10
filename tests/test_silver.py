"""Unit tests for the bronze -> silver PySpark transform (runs Spark locally)."""
from pulselake.transform.silver import read_silver_hour, run

DATE, HOUR = "2025-01-15", 14


def run_fixture(spark, lake):
    return run(spark, DATE, HOUR, lake["bronze"], lake["silver"], lake["quarantine"])


def test_counts_good_bad_and_duplicates(spark, lake):
    stats = run_fixture(spark, lake)
    assert stats["rows_in"] == 43
    assert stats["rows_good"] == 40
    assert stats["rows_bad"] == 2
    assert stats["rows_duplicate"] == 1


def test_silver_is_typed_and_flattened(spark, lake):
    run_fixture(spark, lake)
    df = read_silver_hour(spark, DATE, HOUR, lake["silver"])
    types = dict(df.dtypes)
    assert types["event_id"] == "bigint"
    assert types["created_at"] == "timestamp"
    assert types["commit_count"] == "int"
    push = df.filter("event_type = 'PushEvent'").collect()
    assert all(r.commit_count is not None for r in push)
    watch = df.filter("event_type = 'WatchEvent'").collect()
    assert {r.action for r in watch} == {"started"}


def test_bot_flag(spark, lake):
    run_fixture(spark, lake)
    df = read_silver_hour(spark, DATE, HOUR, lake["silver"])
    bots = [r.actor_login for r in df.filter("is_bot").collect()]
    assert bots == ["dependabot[bot]"]


def test_bad_rows_go_to_quarantine(spark, lake):
    run_fixture(spark, lake)
    bad = spark.read.parquet(f"{lake['quarantine']}/date={DATE}/hour={HOUR}/")
    assert bad.count() == 2


def test_rerun_is_idempotent(spark, lake):
    run_fixture(spark, lake)
    run_fixture(spark, lake)  # same hour again: partition replaced, not appended
    assert read_silver_hour(spark, DATE, HOUR, lake["silver"]).count() == 40


def test_rerun_leaves_other_hours_alone(spark, lake, tmp_path):
    import shutil
    from pathlib import Path
    other = Path(lake["bronze"]) / f"date={DATE}" / "hour=15"
    other.mkdir(parents=True)
    shutil.copy(Path(lake["bronze"]) / f"date={DATE}" / f"hour={HOUR}" / "events.json.gz", other)
    run(spark, DATE, 15, lake["bronze"], lake["silver"], lake["quarantine"])
    run_fixture(spark, lake)
    assert read_silver_hour(spark, DATE, 15, lake["silver"]).count() == 40
