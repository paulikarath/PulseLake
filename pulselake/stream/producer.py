"""Phase 5: replay GH Archive events into Kafka as a live feed.

Reads an hour from the bronze layer (or a local .json.gz file) and publishes each
event to the `github.events` topic, keyed by repo name so each repo's events stay
in order within one partition.

Examples:
  python -m pulselake.stream.producer --date 2025-01-15 --hour 14 --speed 60
  python -m pulselake.stream.producer --file tests/fixtures/sample.json.gz --speed 0
--speed is a multiple of real time (60 = one hour of events in one minute);
0 means as fast as possible.
"""
from __future__ import annotations

import argparse
import gzip
import io
import json
import logging
import time

from confluent_kafka import Producer

from pulselake import config
from pulselake.stream.rules import parse_ts

log = logging.getLogger(__name__)


def open_source(args):
    if args.file:
        return gzip.open(args.file, "rt", encoding="utf-8")
    from datetime import datetime

    from pulselake.ingest.download import bronze_key, s3_client
    ts = datetime.strptime(f"{args.date} {args.hour}", "%Y-%m-%d %H")
    body = s3_client().get_object(Bucket=config.BUCKET, Key=bronze_key(ts))["Body"]
    return io.TextIOWrapper(gzip.GzipFile(fileobj=body), encoding="utf-8")


def replay(lines, producer: Producer, topic: str, speed: float) -> int:
    sent, first_event, start_wall = 0, None, time.monotonic()
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
            key = ev["repo"]["name"]
        except (ValueError, KeyError, TypeError):
            producer.produce(config.KAFKA_DLQ_TOPIC, value=line.encode())
            continue

        if speed > 0:  # pace by event time
            ts = parse_ts(ev["created_at"])
            first_event = first_event or ts
            due = (ts - first_event).total_seconds() / speed
            lag = due - (time.monotonic() - start_wall)
            if lag > 0:
                time.sleep(lag)

        while True:
            try:
                producer.produce(topic, key=key.encode(), value=line.encode())
                break
            except BufferError:  # local queue full: let it drain
                producer.poll(0.5)
        producer.poll(0)
        sent += 1
        if sent % 10_000 == 0:
            log.info("sent %d events", sent)
    producer.flush(30)
    return sent


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--date")
    p.add_argument("--hour", type=int)
    p.add_argument("--file")
    p.add_argument("--speed", type=float, default=60.0)
    args = p.parse_args()
    if not args.file and (args.date is None or args.hour is None):
        p.error("give --file, or --date and --hour")

    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True,   # no duplicates from producer retries
        "linger.ms": 50,              # small batches for throughput
        "compression.type": "lz4",
    })
    with open_source(args) as fh:
        n = replay(fh, producer, config.KAFKA_TOPIC, args.speed)
    log.info("done: %d events sent to %s", n, config.KAFKA_TOPIC)


if __name__ == "__main__":
    main()
