"""Unit tests for the streaming anomaly rules (pure Python, no Kafka needed)."""
from datetime import datetime, timedelta, timezone

from pulselake.stream.rules import ActorBurst, Detector, FreshAccountSwarm, StarBurst

T0 = datetime(2025, 1, 15, 14, 0, tzinfo=timezone.utc)


def ev(actor_id, repo="o/r", etype="PushEvent", ts=T0, login=None, eid="1"):
    return {"id": eid, "type": etype, "actor": {"id": actor_id, "login": login or f"u{actor_id}"},
            "repo": {"id": hash(repo) % 10_000, "name": repo},
            "created_at": ts.isoformat().replace("+00:00", "Z")}


def test_actor_burst_fires_on_spike_not_on_steady_traffic():
    rule = ActorBurst(min_events=30, z_limit=4.0)
    alerts = []
    # steady: one event every 30 s for 2 hours
    for i in range(240):
        alerts.append(rule.observe(ev(1), T0 + timedelta(seconds=30 * i)))
    assert not any(alerts)
    # spike: 60 events inside 30 seconds
    t = T0 + timedelta(hours=2, minutes=5)
    burst = [rule.observe(ev(1), t + timedelta(milliseconds=500 * i)) for i in range(60)]
    fired = [a for a in burst if a]
    assert len(fired) == 1, "one alert per window, not one per event"
    assert fired[0]["rule"] == "actor_burst" and fired[0]["count"] >= 30


def test_star_burst():
    rule = StarBurst(min_stars=15, ratio_limit=10)
    quiet = [rule.observe(ev(i, etype="WatchEvent"), T0 + timedelta(minutes=30 * i)) for i in range(10)]
    assert not any(quiet)
    t = T0 + timedelta(hours=6)
    spike = [rule.observe(ev(100 + i, etype="WatchEvent"), t + timedelta(seconds=10 * i)) for i in range(40)]
    assert any(a and a["rule"] == "star_burst" for a in spike)


def test_star_burst_ignores_other_event_types():
    rule = StarBurst(min_stars=2, ratio_limit=1)
    assert all(rule.observe(ev(i, etype="PushEvent"), T0) is None for i in range(50))


def test_fresh_account_swarm():
    rule = FreshAccountSwarm(min_fresh=20)
    out = [rule.observe(ev(500 + i, etype="WatchEvent", repo="target/repo"),
                        T0 + timedelta(seconds=30 * i)) for i in range(25)]
    assert any(a and a["rule"] == "fresh_account_swarm" for a in out)


def test_old_accounts_do_not_count_as_fresh():
    rule = FreshAccountSwarm(min_fresh=20)
    for i in range(25):  # all actors seen two days earlier
        rule.observe(ev(700 + i), T0 - timedelta(days=2))
    out = [rule.observe(ev(700 + i, etype="WatchEvent", repo="target/repo"),
                        T0 + timedelta(seconds=30 * i)) for i in range(25)]
    assert not any(out)


def test_detector_skips_declared_bots():
    d = Detector(rules=[ActorBurst(min_events=1, z_limit=-100)])
    assert d.observe(ev(9, login="renovate[bot]")) == []
    assert d.observe(ev(9, login="human")) != []
