"""Synthetic revisions use a disposable database, separate from the warehouse."""

import hashlib
import io
import zipfile
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import dagster as dg
import httpx
import pyarrow.parquet as pq
import pytest

from pe_platform import bronze, ingest, storage
from pe_platform.assets import common
from pe_platform.sources import DiscoveryFailure, RemoteFile


class Lake(dict):
    def download_file(self, bucket, key, path):
        Path(path).write_bytes(self[key])

    def close(self):
        pass

    def upload_file(self, path, bucket, key):
        self[key] = Path(path).read_bytes()

    def put_object(self, *, Bucket, Key, Body):
        self[Key] = Body


def archive(data, include_empty=True):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("fund.tsv", data)
        if include_empty:
            z.writestr("empty.tsv", "id\n")
    return buf.getvalue()


@pytest.fixture
def lake(monkeypatch):
    objects = Lake()
    monkeypatch.setattr(storage, "s3", lambda: objects)
    monkeypatch.setattr(storage, "bucket", lambda: "test")
    return objects


@pytest.fixture
def upstream(monkeypatch):
    """A local web server. Each request takes the next (status, body)."""
    replies = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            status, body = replies.pop(0)
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    monkeypatch.setattr(ingest._fetch.retry, "sleep", lambda seconds: None)
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        yield f"http://127.0.0.1:{server.server_port}/a.zip", replies
        server.shutdown()


def test_download_records_only_a_complete_stored_archive(lake, upstream, monkeypatch, connect):
    url, replies = upstream
    source, good = uuid4().hex, archive("id\n1\n")
    remote = RemoteFile(source, "a.zip", "Q1", "A", url, "etag", "A", None, size=len(good))
    damaged = good.replace(b"id\n1\n", b"id\n2\n", 1)  # Stored uncompressed, so the CRC is now wrong.

    def download(*answers, remote=remote):
        replies[:] = answers
        ingest.download(remote, {}, "run")

    def records():
        with connect() as conn:
            return conn.execute(
                "SELECT raw_key, sha256, size_bytes FROM ops.ingestion_file WHERE source=%s",
                (source,)).fetchall()

    with pytest.raises(ValueError, match="expected .* bytes"):
        download((200, good + b"x"))
    with pytest.raises(ValueError, match="corrupt member"):
        download((200, damaged))
    with pytest.raises(httpx.HTTPStatusError):  # A missing file is not worth a retry.
        download((404, b""), (200, good))
    with monkeypatch.context() as patch:
        patch.setattr(lake, "upload_file", Mock(side_effect=OSError("lake is down")))
        with pytest.raises(OSError, match="lake is down"):
            download((200, good))
    assert (dict(lake), records()) == ({}, [])

    key = f"raw/{source}/period=Q1/version=A/a.zip"
    expected = [{"raw_key": key, "sha256": hashlib.sha256(good).hexdigest(),
                 "size_bytes": len(good)}]
    download((503, b"busy"), (200, good))
    assert (dict(lake), records()) == ({key: good}, expected)
    download((200, good))  # Another run got here first.
    with pytest.raises(ValueError, match="Conflicting archive"):
        other = archive("id\n3\n")
        download((200, other), remote=replace(remote, size=len(other)))
    assert (dict(lake), records()) == ({key: good}, expected)


def test_bad_archive_and_reject_gate_publish_nothing(lake):
    raw = lake["raw"] = archive("id\tname\n1\n")
    record = {"raw_key": "raw", "size_bytes": len(raw), "sha256": "bad"}
    with pytest.raises(ValueError, match="integrity"):
        bronze._write_archive(record, ingest.form_d_table_name, "\t", "run")
    record["sha256"] = hashlib.sha256(raw).hexdigest()
    with pytest.raises(ValueError, match="malformed"):
        bronze._write_archive(record, ingest.form_d_table_name, "\t", "run")
    assert list(lake) == ["raw"]


def test_replacement_visibility_and_recovery(lake, monkeypatch, connect):
    source = uuid4().hex
    with connect() as conn:
        for version in ("A", "B", "C"):
            data = "id\tname\n1\tA\n2\tB\n" + ("3\n" if version == "A" else "")
            raw = lake[version] = archive(data, include_empty=version != "C")
            conn.execute(
                """INSERT INTO ops.ingestion_file
                   (source,file_name,version,period,raw_key,size_bytes,sha256,downloaded_at)
                   VALUES (%s,'test.zip',%s,'2026-Q1',%s,%s,%s,clock_timestamp())""",
                (source, version, version, len(raw), hashlib.sha256(raw).hexdigest()),
            )
    a, b, c = storage.pending_bronze(source)

    def publish(record):
        return bronze.publish(record, ingest.form_d_table_name, "\t", "test")

    def current():
        with connect() as reader:
            reader.execute("SET statement_timeout = '1s'")
            return reader.execute(
                "SELECT version FROM ops.current_bronze_revision WHERE source=%s", (source,)
            ).fetchone()["version"]

    assert publish(a)["tables"] == 2
    previous = lake.copy()
    assert current() == "A"
    upload = lake.upload_file

    def interrupt(path, bucket, key):
        upload(path, bucket, key)
        assert current() == "A"
        raise OSError("interrupted upload")

    with monkeypatch.context() as patch:
        patch.setattr(lake, "upload_file", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            publish(b)
    commit = storage.publish_bronze

    def interrupt_commit(conn, *args):
        with conn.transaction():
            commit(conn, *args)
            assert current() == "A"
            raise RuntimeError("interrupted commit")

    with monkeypatch.context() as patch:
        patch.setattr(storage, "publish_bronze", interrupt_commit)
        with pytest.raises(RuntimeError, match="interrupted commit"):
            publish(b)
    assert current() == "A"
    assert storage.pending_bronze(source) == [b, c]
    assert publish(b)["rejected_rows"] == 0
    assert current() == "B"
    assert publish(b) is None
    assert publish(c)["tables"] == 1
    assert current() == "C"
    assert not storage.pending_bronze(source)
    assert all(lake[k] == v for k, v in previous.items())
    assert sum(k.startswith("rejects/") for k in lake) == 1
    for key in lake:
        if key.startswith("bronze/"):
            table = pq.ParquetFile(io.BytesIO(lake[key])).read()
            assert table.column_names[-2:] == ["_source_file", "_source_version"]


@pytest.mark.parametrize("tables", [None, 2])  # None: converted before v1.0 recorded its tables.
def test_converted_archive_without_its_inventory_is_refused(tables, lake, connect):
    source = uuid4().hex
    with connect() as conn:
        conn.execute(
            """INSERT INTO ops.ingestion_file
               (source,file_name,version,period,raw_key,size_bytes,sha256,downloaded_at,
                bronze_at,bronze_rows,rejected_rows,bronze_table_count)
               VALUES (%s,'test.zip','A','Q1','A',1,repeat('a',64),now(),now(),2,1,%s)""",
            (source, tables),
        )
    with pytest.raises(ValueError, match="Inconsistent bronze inventory .* older than v1.0"):
        storage.pending_bronze(source)


def test_one_bad_file_stops_no_other_until_a_newer_version_works(lake, monkeypatch, connect):
    source = uuid4().hex
    monkeypatch.setitem(common.BRONZE_FORMATS, source, (ingest.form_d_table_name, "\t"))
    good, bad = "id\tname\n1\tA\n", "id\tname\n1\n"

    def remote(version, period):
        return RemoteFile(source, f"{period}.zip", period, version, "url", "etag", version, None)

    files = {remote("A", "Q1"): bad, remote("A", "Q2"): None, remote("A", "Q3"): good}

    def download(remote, headers, run_id):
        if files[remote] is None:
            raise OSError("no route")
        key = f"{remote.period}/{remote.version}"
        raw = lake[key] = archive(files[remote])
        with connect() as conn:
            conn.execute(
                """INSERT INTO ops.ingestion_file
                   (source,file_name,version,period,raw_key,size_bytes,sha256,downloaded_at,
                    source_marker_type,source_marker)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,clock_timestamp(),'etag',%s)""",
                (source, remote.name, remote.version, remote.period, key, len(raw),
                 hashlib.sha256(raw).hexdigest(), remote.version),
            )

    lookups = [DiscoveryFailure("Q4.zip", "Q4", "HTTP 404")]

    @dg.asset
    def raw(context: dg.AssetExecutionContext):
        return common.download_new(context, source, list(files), {}, tuple(lookups))

    @dg.asset(deps=[raw])
    def lake_bronze(context: dg.AssetExecutionContext):
        return common.load_bronze(context, source)

    @dg.asset(deps=[lake_bronze])
    def loaded(context: dg.AssetExecutionContext):
        return common.load_warehouse(context, source)

    monkeypatch.setattr(ingest, "download", download)
    monkeypatch.setattr(storage, "s3_client", lambda: lake)

    def run():
        result = dg.materialize([raw, lake_bronze, loaded], raise_on_error=False)
        with connect() as conn:
            rows = conn.execute(
                "SELECT period, version FROM ops.current_warehouse_revision WHERE source=%s"
                " ORDER BY period", (source,)).fetchall()
        error = "" if result.success else result.failure_data_for_node("loaded").error.to_string()
        return [(r["period"], r["version"]) for r in rows], error

    done, error = run()
    assert done == [("Q3", "A")]
    assert "Q4.zip (Q4 discovery)" in error
    assert "'Q1.zip (A)': 'ValueError'" in error and "'Q2.zip (A)': 'OSError'" in error
    # A run re-executed from this failure skips the first steps but still names their files.
    with dg.DagsterInstance.ephemeral() as instance:
        failed = dg.materialize([raw, lake_bronze, loaded], instance=instance, raise_on_error=False)
        repeat = SimpleNamespace(run_id=str(uuid4()), parent_run_id=failed.run_id)
        assert common._failed_files(SimpleNamespace(instance=instance, run=repeat)) == {
            "Q1.zip (A)": "ValueError", "Q2.zip (A)": "OSError",
            "Q4.zip (Q4 discovery)": "HTTP 404"}
    # The corrected Q1 arrives. The broken version is tried again but no longer fails the run.
    lookups.clear()
    files.update({remote("B", "Q1"): good, remote("A", "Q2"): good, remote("A", "Q4"): good})
    assert run() == ([("Q1", "B"), ("Q2", "A"), ("Q3", "A"), ("Q4", "A")], "")
    assert [r["version"] for r in storage.pending_bronze(source)] == ["A"]
    assert run()[1] == ""
