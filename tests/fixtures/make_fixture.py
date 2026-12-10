"""Generate tests/fixtures/sample_events.json.gz: a small, deterministic GH Archive-like hour.

Contents (used by the tests, so keep these numbers in sync with tests/test_silver.py):
  * 40 valid events across 6 event types
  * 1 exact duplicate of a valid event      -> dropped by dedup
  * 2 invalid events (missing actor, bad id) -> quarantined
Total lines: 43

Run: python tests/fixtures/make_fixture.py
"""
from __future__ import annotations

import gzip
import json
from pathlib import Path

OUT = Path(__file__).with_name("sample_events.json.gz")
TYPES = ["PushEvent", "WatchEvent", "ForkEvent", "IssuesEvent", "PullRequestEvent", "IssueCommentEvent"]
VALID, DUPLICATES, INVALID = 40, 1, 2


def payload_for(event_type: str, i: int) -> dict:
    if event_type == "PushEvent":
        return {"ref": "refs/heads/main", "size": i % 4 + 1, "commits": [{"sha": f"{i:040d}"}]}
    if event_type == "WatchEvent":
        return {"action": "started"}
    if event_type == "ForkEvent":
        return {"forkee": {"full_name": f"forker{i}/repo{i % 5}"}}
    if event_type == "IssuesEvent":
        return {"action": "opened", "issue": {"number": i}}
    if event_type == "PullRequestEvent":
        return {"action": "opened", "pull_request": {"merged": False}}
    return {"action": "created", "comment": {"body": "x" * i}}


def make_events() -> list[dict]:
    events = []
    for i in range(VALID):
        et = TYPES[i % len(TYPES)]
        login = "dependabot[bot]" if i == 7 else f"user{i % 12}"
        events.append({
            "id": str(40000000000 + i),
            "type": et,
            "actor": {"id": 1000 + (i % 12), "login": login},
            "repo": {"id": 5000 + (i % 5), "name": f"owner{i % 5}/repo{i % 5}"},
            "payload": payload_for(et, i),
            "public": True,
            "created_at": f"2025-01-15T14:{i % 60:02d}:{(i * 7) % 60:02d}Z",
        })
    events.append(dict(events[3]))                       # exact duplicate
    events.append({**events[0], "id": "41000000001", "actor": None})          # missing actor
    events.append({**events[1], "id": "not-a-number"})                         # bad id
    return events


def write(path: Path = OUT) -> Path:
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for ev in make_events():
            fh.write(json.dumps(ev) + "\n")
    return path


if __name__ == "__main__":
    print(write())
