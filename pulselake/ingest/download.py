"""Phase 1: download one hour of GH Archive into the bronze layer.

Idempotent: if the object already exists in the lake, the download is
skipped, so re-running an hour never duplicates data.
"""
from __future__ import annotations

import logging
from datetime import datetime

import boto3
import requests
from botocore.exceptions import ClientError

from pulselake import config

log = logging.getLogger(__name__)


class SourceNotReady(Exception):
    """GH Archive has not published this hour yet (HTTP 404)."""


def s3_client():
    kwargs = dict(aws_access_key_id=config.S3_ACCESS_KEY,
                  aws_secret_access_key=config.S3_SECRET_KEY)
    if config.S3_ENDPOINT:
        kwargs["endpoint_url"] = config.S3_ENDPOINT
    return boto3.client("s3", **kwargs)


def bronze_key(ts: datetime) -> str:
    return f"bronze/date={ts:%Y-%m-%d}/hour={ts.hour}/events.json.gz"


def source_url(ts: datetime) -> str:
    # GH Archive hours have no leading zero: 2025-01-15-9.json.gz
    return f"{config.GHARCHIVE_URL}/{ts:%Y-%m-%d}-{ts.hour}.json.gz"


def object_exists(s3, key: str) -> bool:
    try:
        s3.head_object(Bucket=config.BUCKET, Key=key)
        return True
    except ClientError as err:
        if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def download_hour(ts: datetime, s3=None, session=None) -> dict:
    """Stream one GH Archive hour into bronze. Returns {key, bytes, skipped}."""
    s3 = s3 or s3_client()
    session = session or requests.Session()
    key = bronze_key(ts)

    if object_exists(s3, key):
        log.info("bronze object %s already exists, skipping", key)
        size = s3.head_object(Bucket=config.BUCKET, Key=key)["ContentLength"]
        return {"key": key, "bytes": size, "skipped": True}

    url = source_url(ts)
    log.info("downloading %s", url)
    with session.get(url, stream=True, timeout=300) as resp:
        if resp.status_code == 404:
            raise SourceNotReady(url)
        resp.raise_for_status()
        # Stream straight to object storage: the file never sits in memory.
        s3.upload_fileobj(resp.raw, config.BUCKET, key)

    size = s3.head_object(Bucket=config.BUCKET, Key=key)["ContentLength"]
    if size == 0:
        raise ValueError(f"downloaded file for {url} is empty")
    return {"key": key, "bytes": size, "skipped": False}


if __name__ == "__main__":  # manual run: python -m pulselake.ingest.download 2025-01-15 14
    import sys
    logging.basicConfig(level=logging.INFO)
    day, hour = sys.argv[1], int(sys.argv[2])
    print(download_hour(datetime.strptime(f"{day} {hour}", "%Y-%m-%d %H")))
