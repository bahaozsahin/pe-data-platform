"""A valid ZIP can still belong to a different revision than the HEAD response."""

import io
import zipfile
from datetime import UTC, datetime
from unittest.mock import MagicMock

import httpx
import pytest

from pe_platform import ingest, sources, storage

DATE = "Wed, 01 Apr 2026 08:15:00 GMT"
ETAG = {"etag": 'W/"a:b"'}
FALLBACK = {"last-modified": DATE}


def remote(headers):
    return sources.form_d_file(
        "2026q1_d.zip", "2026-Q1", "https://example.test/archive", httpx.Headers(headers),
    )


@pytest.mark.parametrize(("expected", "received"), [
    (ETAG, {"etag": 'W/"a-b"'}),  # Same normalized version.
    (ETAG, {"etag": '"a:b"'}),
    (ETAG, FALLBACK),
    (ETAG, {}),
    (ETAG, {"etag": '""'}),
    (FALLBACK, {"last-modified": "Thu, 02 Apr 2026 08:15:00 GMT"}),
    (FALLBACK, FALLBACK | ETAG),
    ({"etag": DATE}, FALLBACK),  # Same marker text but a different type.
])
def test_revision_mismatch_stops_before_read_or_publication(monkeypatch, expected, received):
    calls = []

    def body():
        pytest.fail("read bytes from an unverified revision")
        yield b""

    def send(self, request):
        calls.append(request.method)
        return httpx.Response(200, headers=received, content=body())

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", send)
    monkeypatch.setattr(storage, "warehouse", lambda: pytest.fail("unexpected audit write"))
    monkeypatch.setattr(storage, "s3", lambda: pytest.fail("unexpected upload"))
    with pytest.raises(ingest.RevisionMismatch):
        ingest.download(remote(expected), {}, "run")
    assert calls == ["GET"]


@pytest.mark.parametrize("marker", [ETAG, FALLBACK])
def test_rediscovery_archives_only_matching_bytes_and_get_time(monkeypatch, marker):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("submission.tsv", "id\n1\n")
    calls = []

    def send(self, request):
        calls.append(request.method)
        return httpx.Response(200, headers=marker | FALLBACK, content=data.getvalue())

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", send)
    lake, db = MagicMock(), MagicMock()
    conn = db.return_value.__enter__.return_value
    conn.execute.return_value.fetchone.return_value = None
    monkeypatch.setattr(storage, "warehouse", db)
    monkeypatch.setattr(storage, "s3", lambda: lake)
    monkeypatch.setattr(storage, "bucket", lambda: "test")
    with pytest.raises(ingest.RevisionMismatch):
        ingest.download(remote({"etag": "old"}), {}, "first")
    db.assert_not_called()
    assert not lake.mock_calls

    current = remote(marker)
    ingest.download(current, {}, "second")
    assert calls == ["GET", "GET"]
    lake.upload_file.assert_called_once()
    sql, fields = conn.execute.call_args.args
    assert "INSERT INTO ops.ingestion_file" in sql
    assert fields[2] == current.version
    assert fields[8:] == (current.marker_type, current.marker,
                          datetime(2026, 4, 1, 8, 15, tzinfo=UTC), "second")
