"""Producer and detector plumbing, with fake Kafka clients (no broker needed)."""
import gzip
import json
from datetime import datetime, timezone

from pulselake import config
from pulselake.stream.detector import alert_upsert
from pulselake.stream.producer import replay
from tests.conftest import FIXTURE


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, value, key=None):
        self.sent.append((topic, key, value))

    def poll(self, _):
        return 0

    def flush(self, _=None):
        return 0


def test_replay_keys_by_repo_and_sends_bad_lines_to_dlq():
    lines = ['{"repo": {"name": "a/b"}, "created_at": "2025-01-15T14:00:00Z"}',
             "this is not json",
             '{"repo": {"name": "c/d"}, "created_at": "2025-01-15T14:00:01Z"}']
    p = FakeProducer()
    sent = replay(lines, p, config.KAFKA_TOPIC, speed=0)
    assert sent == 2
    assert [k for t, k, _ in p.sent if t == config.KAFKA_TOPIC] == [b"a/b", b"c/d"]
    assert [t for t, _, _ in p.sent].count(config.KAFKA_DLQ_TOPIC) == 1


def test_replay_of_fixture_file():
    p = FakeProducer()
    with gzip.open(FIXTURE, "rt") as fh:
        sent = replay(fh, p, config.KAFKA_TOPIC, speed=0)
    # the fixture's line with "actor": null still has a repo, so it is forwarded;
    # validation of required fields happens downstream
    assert sent == 43


def test_alert_upsert_is_keyed_by_rule_entity_and_window():
    end = datetime(2025, 1, 15, 14, 5, tzinfo=timezone.utc)
    alert = {"rule": "actor_burst", "entity_id": 42, "entity_name": "u42", "count": 50,
             "window_seconds": 60, "window_end": end}
    op1, op2 = alert_upsert(alert), alert_upsert({**alert, "count": 55})
    assert op1._filter == op2._filter == {"rule": "actor_burst", "entity_id": 42,
                                          "bucket": int(end.timestamp() // 60)}
    assert op1._doc["$setOnInsert"]["status"] == "open"
    assert json.dumps(op1._filter)  # serialisable key
