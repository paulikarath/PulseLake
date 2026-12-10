"""Ingest tests with fake S3 and HTTP clients (no network)."""
import io
from datetime import datetime

import pytest
from botocore.exceptions import ClientError

from pulselake.ingest import download as dl

TS = datetime(2025, 1, 15, 9)


class FakeS3:
    def __init__(self):
        self.objects = {}

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def upload_fileobj(self, fileobj, bucket, key):
        self.objects[key] = fileobj.read()


class FakeResponse:
    def __init__(self, status, body=b""):
        self.status_code, self.raw = status, io.BytesIO(body)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeSession:
    def __init__(self, status=200, body=b"gzipped-bytes"):
        self.status, self.body, self.calls = status, body, []

    def get(self, url, **kw):
        self.calls.append(url)
        return FakeResponse(self.status, self.body)


def test_url_and_key_have_no_leading_zero_hour():
    assert dl.source_url(TS).endswith("/2025-01-15-9.json.gz")
    assert dl.bronze_key(TS) == "bronze/date=2025-01-15/hour=9/events.json.gz"


def test_download_writes_to_bronze():
    s3, http = FakeS3(), FakeSession()
    out = dl.download_hour(TS, s3=s3, session=http)
    assert out == {"key": dl.bronze_key(TS), "bytes": len(b"gzipped-bytes"), "skipped": False}


def test_second_run_is_skipped():
    s3, http = FakeS3(), FakeSession()
    dl.download_hour(TS, s3=s3, session=http)
    out = dl.download_hour(TS, s3=s3, session=http)
    assert out["skipped"] is True
    assert len(http.calls) == 1


def test_404_means_not_ready():
    with pytest.raises(dl.SourceNotReady):
        dl.download_hour(TS, s3=FakeS3(), session=FakeSession(status=404))


def test_empty_file_is_rejected():
    with pytest.raises(ValueError):
        dl.download_hour(TS, s3=FakeS3(), session=FakeSession(body=b""))
