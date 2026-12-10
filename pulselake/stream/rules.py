"""Phase 6: anomaly detection rules (the Trust & Safety layer).

Baselines are updated at most once per window per entity, never per event:
otherwise a burst would raise its own baseline while it happens and hide itself.

All rules work on event time (`created_at`), not wall-clock time, so a replay at
60x speed gives the same alerts as live traffic. Each rule keeps bounded
in-memory state and returns an alert dict or None for every event it sees.

Thresholds are starting points: tune them on your own data and record the
precision you measure on hand-labelled alerts.
"""
from __future__ import annotations

import math
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


@dataclass
class ActorBurst:
    """One actor suddenly producing far more events than their own baseline."""
    window: timedelta = timedelta(seconds=60)
    z_limit: float = 4.0
    min_events: int = 30
    alpha: float = 0.05                       # EWMA smoothing for the baseline
    idle_ttl: timedelta = timedelta(hours=1)  # forget actors idle this long
    windows: dict = field(default_factory=lambda: defaultdict(deque))
    mean: dict = field(default_factory=lambda: defaultdict(float))
    var: dict = field(default_factory=lambda: defaultdict(lambda: 1.0))
    last_alert: dict = field(default_factory=dict)
    last_update: dict = field(default_factory=dict)

    def observe(self, ev: dict, ts: datetime) -> dict | None:
        actor_id = ev["actor"]["id"]
        w = self.windows[actor_id]
        w.append(ts)
        while w and ts - w[0] > self.window:
            w.popleft()
        n = len(w)

        mu, var = self.mean[actor_id], self.var[actor_id]
        z = (n - mu) / math.sqrt(var)
        last = self.last_update.get(actor_id)
        if last is None or ts - last >= self.window:      # score first, update once per window
            diff = n - mu
            self.mean[actor_id] = mu + self.alpha * diff
            self.var[actor_id] = max((1 - self.alpha) * (var + self.alpha * diff * diff), 1.0)
            self.last_update[actor_id] = ts

        if n >= self.min_events and z > self.z_limit:
            # one alert per actor per window, not one per event
            if ts - self.last_alert.get(actor_id, datetime.min.replace(tzinfo=ts.tzinfo)) < self.window:
                return None
            self.last_alert[actor_id] = ts
            return {"rule": "actor_burst", "entity_type": "actor", "entity_id": actor_id,
                    "entity_name": ev["actor"].get("login"), "count": n, "z_score": round(z, 2),
                    "window_seconds": int(self.window.total_seconds()), "window_end": ts}
        return None

    def evict_idle(self, now: datetime) -> None:
        stale = [a for a, w in self.windows.items() if not w or now - w[-1] > self.idle_ttl]
        for a in stale:
            self.windows.pop(a, None)
            self.mean.pop(a, None)
            self.var.pop(a, None)
            self.last_alert.pop(a, None)
            self.last_update.pop(a, None)


@dataclass
class StarBurst:
    """A repo receiving stars (WatchEvent) far faster than its usual rate."""
    window: timedelta = timedelta(minutes=10)
    ratio_limit: float = 10.0
    min_stars: int = 15
    alpha: float = 0.1
    stars: dict = field(default_factory=lambda: defaultdict(deque))
    baseline: dict = field(default_factory=dict)   # repo -> EWMA of stars per window
    last_alert: dict = field(default_factory=dict)
    last_update: dict = field(default_factory=dict)

    def observe(self, ev: dict, ts: datetime) -> dict | None:
        if ev.get("type") != "WatchEvent":
            return None
        repo = ev["repo"]["name"]
        w = self.stars[repo]
        w.append(ts)
        while w and ts - w[0] > self.window:
            w.popleft()
        n = len(w)
        base = self.baseline.get(repo, 1.0)
        last = self.last_update.get(repo)
        if last is None or ts - last >= self.window:      # update once per window
            self.baseline[repo] = base + self.alpha * (n - base)
            self.last_update[repo] = ts

        if n >= self.min_stars and n > self.ratio_limit * base:
            last = self.last_alert.get(repo)
            if last and ts - last < self.window:
                return None
            self.last_alert[repo] = ts
            return {"rule": "star_burst", "entity_type": "repo", "entity_id": ev["repo"]["id"],
                    "entity_name": repo, "count": n, "baseline": round(base, 2),
                    "window_seconds": int(self.window.total_seconds()), "window_end": ts}
        return None


@dataclass
class FreshAccountSwarm:
    """Many actors never seen before starring the same repo in a short window."""
    window: timedelta = timedelta(minutes=30)
    fresh_for: timedelta = timedelta(hours=24)
    min_fresh: int = 20
    first_seen: dict = field(default_factory=dict)          # actor -> first event time
    fresh_stars: dict = field(default_factory=lambda: defaultdict(deque))  # repo -> (ts, actor)
    last_alert: dict = field(default_factory=dict)

    def observe(self, ev: dict, ts: datetime) -> dict | None:
        actor = ev["actor"]["id"]
        self.first_seen.setdefault(actor, ts)
        if ev.get("type") != "WatchEvent":
            return None
        if ts - self.first_seen[actor] > self.fresh_for:
            return None
        repo = ev["repo"]["name"]
        w = self.fresh_stars[repo]
        w.append((ts, actor))
        while w and ts - w[0][0] > self.window:
            w.popleft()
        distinct = len({a for _, a in w})
        if distinct >= self.min_fresh:
            last = self.last_alert.get(repo)
            if last and ts - last < self.window:
                return None
            self.last_alert[repo] = ts
            return {"rule": "fresh_account_swarm", "entity_type": "repo",
                    "entity_id": ev["repo"]["id"], "entity_name": repo,
                    "count": distinct, "window_seconds": int(self.window.total_seconds()),
                    "window_end": ts}
        return None


class Detector:
    """Runs every rule over each event. Bots that announce themselves are skipped."""

    def __init__(self, rules=None):
        self.rules = rules or [ActorBurst(), StarBurst(), FreshAccountSwarm()]
        self.seen = 0

    def observe(self, ev: dict) -> list[dict]:
        login = (ev.get("actor") or {}).get("login") or ""
        if login.endswith("[bot]"):
            return []
        ts = parse_ts(ev["created_at"])
        self.seen += 1
        alerts = []
        for rule in self.rules:
            alert = rule.observe(ev, ts)
            if alert:
                alert["sample_event_id"] = ev.get("id")
                alerts.append(alert)
        if self.seen % 50_000 == 0:
            for rule in self.rules:
                if hasattr(rule, "evict_idle"):
                    rule.evict_idle(ts)
        return alerts
