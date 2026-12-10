"""One-time (and re-runnable) setup: lake bucket, Kafka topics, warehouse schema.

Run inside the stack:  docker compose run --rm app python -m pulselake.bootstrap
Every step is idempotent, so running it twice is harmless.
"""
from __future__ import annotations

import logging
import time

log = logging.getLogger("bootstrap")


def retry(fn, what: str, attempts: int = 30, delay: float = 2.0):
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as err:  # service still starting
            if i == attempts:
                raise
            log.info("waiting for %s (%s)", what, err.__class__.__name__)
            time.sleep(delay)


def create_bucket():
    from botocore.exceptions import ClientError

    from pulselake import config
    from pulselake.ingest.download import s3_client
    s3 = s3_client()
    try:
        s3.head_bucket(Bucket=config.BUCKET)
        log.info("bucket %s exists", config.BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=config.BUCKET)
        log.info("created bucket %s", config.BUCKET)


def create_topics():
    from confluent_kafka.admin import AdminClient, NewTopic

    from pulselake import config
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    existing = set(admin.list_topics(timeout=10).topics)
    wanted = [NewTopic(config.KAFKA_TOPIC, num_partitions=6, replication_factor=1),
              NewTopic(config.KAFKA_DLQ_TOPIC, num_partitions=1, replication_factor=1)]
    todo = [t for t in wanted if t.topic not in existing]
    for topic, fut in admin.create_topics(todo).items():
        fut.result()
        log.info("created topic %s", topic)
    if not todo:
        log.info("topics already exist")


def apply_schema():
    from pulselake.load.warehouse import apply_ddl, connect
    with connect() as conn:
        apply_ddl(conn)
    log.info("warehouse schema applied")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    retry(create_bucket, "MinIO")
    retry(create_topics, "Kafka")
    retry(apply_schema, "warehouse PostgreSQL")
    log.info("bootstrap complete")


if __name__ == "__main__":
    main()
