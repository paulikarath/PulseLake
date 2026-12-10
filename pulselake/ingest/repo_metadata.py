"""Second source: repository metadata (language, license) from the GitHub REST API.

Fetches metadata for the most active repos that don't have it yet, saves a
CSV snapshot (the "reference dataset"), and loads it into the warehouse.

Run:  python -m pulselake.ingest.repo_metadata --top 500
Set GITHUB_TOKEN in .env to raise the API rate limit (60/hour without, 5000/hour with).
"""
from __future__ import annotations

import argparse
import csv
import logging
import os
import time
from pathlib import Path

import psycopg
import requests

from pulselake import config

log = logging.getLogger(__name__)
API = "https://api.github.com/repos/"
FIELDS = ["repo_id", "repo_name", "language", "license", "created_at", "stargazers"]


def repos_missing_metadata(conn, top: int) -> list[str]:
    sql = """
        SELECT r.repo_name
        FROM warehouse.fact_events f
        JOIN warehouse.dim_repo r USING (repo_key)
        LEFT JOIN warehouse.ref_repo_metadata m ON m.repo_id = r.repo_id
        WHERE m.repo_id IS NULL
        GROUP BY r.repo_name
        ORDER BY COUNT(*) DESC
        LIMIT %s"""
    return [row[0] for row in conn.execute(sql, (top,))]


def fetch(session: requests.Session, name: str) -> dict | None:
    resp = session.get(API + name, timeout=30)
    if resp.status_code in (404, 451):  # deleted, renamed away, or blocked
        return None
    if resp.status_code == 403 and resp.headers.get("X-RateLimit-Remaining") == "0":
        wait = int(resp.headers.get("X-RateLimit-Reset", time.time() + 60)) - int(time.time())
        log.warning("rate limited, sleeping %ss", max(wait, 1))
        time.sleep(max(wait, 1))
        return fetch(session, name)
    resp.raise_for_status()
    body = resp.json()
    return {
        "repo_id": body["id"],
        "repo_name": body["full_name"],
        "language": body.get("language"),
        "license": (body.get("license") or {}).get("spdx_id"),
        "created_at": body.get("created_at"),
        "stargazers": body.get("stargazers_count"),
    }


def run(top: int, out_dir: Path) -> Path:
    session = requests.Session()
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        session.headers["Authorization"] = f"Bearer {token}"
    session.headers["Accept"] = "application/vnd.github+json"

    with psycopg.connect(config.warehouse_dsn()) as conn:
        names = repos_missing_metadata(conn, top)
        log.info("fetching metadata for %d repos", len(names))
        rows = [r for r in (fetch(session, n) for n in names) if r]

        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / f"repo_metadata_{time.strftime('%Y%m%d_%H%M%S')}.csv"
        with path.open("w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)

        with conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO warehouse.ref_repo_metadata
                    (repo_id, repo_name, language, license, created_at, stargazers)
                VALUES (%(repo_id)s, %(repo_name)s, %(language)s, %(license)s,
                        %(created_at)s, %(stargazers)s)
                ON CONFLICT (repo_id) DO UPDATE SET
                    language = EXCLUDED.language, license = EXCLUDED.license,
                    stargazers = EXCLUDED.stargazers, fetched_at = now()""", rows)
            cur.execute("""
                UPDATE warehouse.dim_repo d
                SET language = m.language, license = m.license
                FROM warehouse.ref_repo_metadata m
                WHERE m.repo_id = d.repo_id""")
        log.info("saved %d rows to %s", len(rows), path)
        return path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--top", type=int, default=500)
    parser.add_argument("--out", type=Path, default=Path("data/reference"))
    args = parser.parse_args()
    run(args.top, args.out)
