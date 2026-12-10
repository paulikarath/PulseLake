"""Phase 5 + 6: Kafka consumer that runs the anomaly rules and stores alerts in MongoDB.

Delivery is at-least-once: offsets are committed only after an event's alerts are
written. After a crash a few events are re-processed; alert writes are upserts on
(rule, entity, window bucket), so duplicates collapse instead of piling up.

Run: python -m pulselake.stream.detector
"""
from __future__ import annotations

import json
import logging
import signal
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer
from pymongo import ASCENDING, MongoClient, UpdateOne
from pymongo.errors import BulkWriteError

from pulselake import config
from pulselake.stream.rules import Detector

log = logging.getLogger(__name__)
RAW_BATCH = 500
COMMIT_EVERY = 1000  # commit offsets every N events (after their writes are durable)


def mongo_collections():
    db = MongoClient(config.MONGO_URI)[config.MONGO_DB]
    alerts, raw = db["anomaly_alerts"], db["raw_events"]
    alerts.create_index([("rule", ASCENDING), ("entity_id", ASCENDING), ("bucket", ASCENDING)],
                        unique=True)
    alerts.create_index([("status", ASCENDING), ("window_end", ASCENDING)])
    raw.create_index("ingested_at", expireAfterSeconds=30 * 24 * 3600)  # TTL: 30 days
    return alerts, raw


def alert_upsert(alert: dict) -> UpdateOne:
    window = alert["window_seconds"]
    bucket = int(alert["window_end"].timestamp() // window)
    key = {"rule": alert["rule"], "entity_id": alert["entity_id"], "bucket": bucket}
    return UpdateOne(key, {
        "$setOnInsert": {"status": "open", "created_at": datetime.now(timezone.utc)},
        "$set": {k: v for k, v in alert.items() if k not in key},
    }, upsert=True)


def flush_raw(raw_col, buffer: list) -> None:
    if not buffer:
        return
    try:
        raw_col.insert_many(buffer, ordered=False)
    except BulkWriteError as err:  # duplicate _id after a replay: expected, ignore
        codes = {e.get("code") for e in err.details.get("writeErrors", [])}
        if codes - {11000}:
            raise
    buffer.clear()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    alerts_col, raw_col = mongo_collections()
    store_raw = config._env("STORE_RAW_EVENTS", "true").lower() == "true"

    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": "anomaly-detector",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    dlq = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    consumer.subscribe([config.KAFKA_TOPIC])
    detector = Detector()

    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    raw_buffer, processed, raised = [], 0, 0
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("kafka error: %s", msg.error())
                continue
            try:
                ev = json.loads(msg.value())
                alerts = detector.observe(ev)
            except (ValueError, KeyError, TypeError) as err:
                log.warning("bad message at offset %s: %s", msg.offset(), err)
                dlq.produce(config.KAFKA_DLQ_TOPIC, value=msg.value())
                dlq.poll(0)
                continue

            if alerts:
                alerts_col.bulk_write([alert_upsert(a) for a in alerts], ordered=False)
                raised += len(alerts)
                for a in alerts:
                    log.info("ALERT %s %s count=%s", a["rule"], a["entity_name"], a["count"])
            if store_raw:
                ev["_id"] = ev.get("id")          # GitHub event id: replays don't duplicate
                ev["ingested_at"] = datetime.now(timezone.utc)
                raw_buffer.append(ev)
                if len(raw_buffer) >= RAW_BATCH:
                    flush_raw(raw_col, raw_buffer)

            processed += 1
            if processed % COMMIT_EVERY == 0:
                flush_raw(raw_col, raw_buffer)       # make writes durable first...
                consumer.commit(asynchronous=False)  # ...then commit offsets
            if processed % 10_000 == 0:
                log.info("processed %d events, %d alerts", processed, raised)
    finally:
        flush_raw(raw_col, raw_buffer)
        try:
            consumer.commit(asynchronous=False)
        except Exception:  # nothing to commit yet
            pass
        consumer.close()
        dlq.flush(10)


if __name__ == "__main__":
    main()
