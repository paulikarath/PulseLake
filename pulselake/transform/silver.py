"""Phase 2: bronze (raw JSON) -> silver (clean, typed Parquet) with PySpark.

- Explicit schema: no full scan for schema inference.
- `payload` is read as raw JSON text, because its shape changes by event type.
- Bad rows (missing or malformed required fields) go to a quarantine folder, not
  silently dropped. Spark 4 runs in ANSI mode, where a plain cast() of a bad value
  fails the whole job; try_cast / try_to_timestamp return NULL instead, so the row
  is quarantined and the job carries on.
- Output is partitioned by the source file's date and hour; with dynamic partition
  overwrite, re-running an hour replaces only that hour.
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pulselake import config

# Must match the Hadoop version bundled with the pinned PySpark (4.0.1 -> Hadoop 3.4.1).
HADOOP_AWS_PACKAGE = os.environ.get("HADOOP_AWS_PACKAGE", "org.apache.hadoop:hadoop-aws:3.4.1")

RAW_SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("actor", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("login", T.StringType()),
    ])),
    T.StructField("repo", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("name", T.StringType()),
    ])),
    T.StructField("payload", T.StringType()),  # kept as raw JSON text
    T.StructField("public", T.BooleanType()),
    T.StructField("created_at", T.StringType()),
])


def build_spark(app_name: str = "pulselake-silver", use_s3: bool = True) -> SparkSession:
    builder = (SparkSession.builder.appName(app_name)
               .master(os.environ.get("SPARK_MASTER", "local[*]"))
               .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
               .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g")))
    if use_s3:
        builder = (builder
                   .config("spark.jars.packages", HADOOP_AWS_PACKAGE)
                   .config("spark.jars.ivy", os.environ.get("SPARK_IVY_DIR", "/tmp/.ivy2"))
                   .config("spark.hadoop.fs.s3a.access.key", config.S3_ACCESS_KEY)
                   .config("spark.hadoop.fs.s3a.secret.key", config.S3_SECRET_KEY)
                   .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                           "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"))
        if config.S3_ENDPOINT:  # MinIO
            builder = (builder
                       .config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
                       .config("spark.hadoop.fs.s3a.path.style.access", "true")
                       .config("spark.hadoop.fs.s3a.connection.ssl.enabled",
                               str(config.S3_ENDPOINT.startswith("https")).lower()))
    return builder.getOrCreate()


def transform(raw: DataFrame, date: str, hour: int) -> tuple[DataFrame, DataFrame]:
    """Flatten and type raw events. Returns (good, bad) DataFrames."""
    events = raw.select(
        F.col("id").try_cast("long").alias("event_id"),
        F.col("type").alias("event_type"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.try_to_timestamp("created_at").alias("created_at"),
        F.get_json_object("payload", "$.action").alias("action"),
        F.get_json_object("payload", "$.size").try_cast("int").alias("commit_count"),
        F.coalesce(F.col("actor.login").endswith("[bot]"), F.lit(False)).alias("is_bot"),
        # Partition by the file's hour, not the event clock: one run = one partition.
        F.lit(date).cast("date").alias("event_date"),
        F.lit(hour).cast("int").alias("event_hour"),
    )

    is_bad = (F.col("event_id").isNull() | F.col("event_type").isNull()
              | F.col("created_at").isNull() | F.col("actor_id").isNull()
              | F.col("repo_id").isNull())

    good = events.filter(~is_bad).dropDuplicates(["event_id"])
    bad = events.filter(is_bad)
    return good, bad


def run(spark: SparkSession, date: str, hour: int,
        bronze_root: str | None = None, silver_root: str | None = None,
        quarantine_root: str | None = None) -> dict:
    bronze_root = bronze_root or config.BRONZE_ROOT
    silver_root = silver_root or config.SILVER_ROOT
    quarantine_root = quarantine_root or config.QUARANTINE_ROOT

    src = f"{bronze_root}/date={date}/hour={hour}/"
    raw = spark.read.schema(RAW_SCHEMA).json(src).cache()
    good, bad = transform(raw, date, hour)
    good = good.cache()
    bad = bad.cache()

    rows_in, rows_good, rows_bad = raw.count(), good.count(), bad.count()
    rows_dup = rows_in - rows_good - rows_bad

    good.write.mode("overwrite").partitionBy("event_date", "event_hour").parquet(silver_root)
    if rows_bad:
        bad.write.mode("overwrite").parquet(f"{quarantine_root}/date={date}/hour={hour}/")

    for df in (raw, good, bad):
        df.unpersist()

    return {"date": date, "hour": hour, "rows_in": rows_in, "rows_good": rows_good,
            "rows_bad": rows_bad, "rows_duplicate": rows_dup}


def read_silver_hour(spark: SparkSession, date: str, hour: int,
                     silver_root: str | None = None) -> DataFrame:
    silver_root = silver_root or config.SILVER_ROOT
    # basePath keeps event_date / event_hour as columns when reading one partition folder
    return (spark.read.option("basePath", silver_root)
            .parquet(f"{silver_root}/event_date={date}/event_hour={hour}"))
