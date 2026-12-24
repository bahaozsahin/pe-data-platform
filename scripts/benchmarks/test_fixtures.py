import csv
import io
import json
from unittest.mock import Mock
from zipfile import ZipFile

import pytest
from datasets import generate
from fixtures import _archive, _check_state, _guard, _validate

TARGET = "pe-verify-bench-selective"


def test_deterministic_zip_includes_nulls_duplicates_and_rejects(tmp_path):
    dataset = tmp_path / "input"
    generate(dataset, scenario="reject-only", sizes=[30, 0])
    digests = []
    for folder in ("first", "second"):
        root = tmp_path / folder
        revision = _validate(dataset, root)["B"]
        raw = _archive(root, revision)
        digests.append(raw["sha256"])
        path = root / raw["raw_key"]
        assert raw["size_bytes"] == path.stat().st_size
        with ZipFile(path) as archive:
            assert not archive.testzip()
            assert archive.namelist() == ["private_fund_001.csv", "private_fund_002.csv"]
            data = archive.read("private_fund_001.csv").decode()
            rows = list(csv.reader(io.StringIO(data)))
            assert len(rows) == 32 and rows[28] == rows[29]
            assert rows[-1] == ["malformed", "missing fields"]
            assert data.splitlines()[1].endswith(",")
            assert data.splitlines()[2].endswith(',""')
            assert len(archive.read("private_fund_002.csv").splitlines()) == 1
    assert digests[0] == digests[1]


@pytest.mark.parametrize("field", ["parquet_key", "rejects_key", "index"])
def test_local_tampering_rejected(tmp_path, field):
    root = tmp_path / "input"
    data = generate(root, scenario="reject-only")
    if field == "index":
        data["revisions"]["B"]["source"] = "form_adv"
        (root / "dataset.json").write_text(json.dumps(data))
    else:
        entry = data["revisions"]["B"]["tables"]["private_fund_001"]
        (root / entry[field]).write_bytes(b"damaged")
    with pytest.raises(ValueError, match="mismatch|Unexpected"):
        _validate(root, tmp_path / "validated")


def test_guard_requires_explicit_isolated_target(monkeypatch):
    conn = Mock()
    monkeypatch.setenv("S3_ENDPOINT", "http://seaweedfs:8333")
    for bucket, cluster, target in [
        ("lake", TARGET, TARGET), (TARGET, "ordinary", TARGET),
        ("ordinary", "ordinary", "ordinary"),
    ]:
        monkeypatch.setenv("S3_BUCKET", bucket)
        conn.execute.return_value.fetchone.return_value = {"cluster_name": cluster}
        with pytest.raises(ValueError, match="isolated"):
            _guard(conn, target)
    monkeypatch.setenv("S3_BUCKET", TARGET)
    conn.execute.return_value.fetchone.side_effect = [{"cluster_name": TARGET}, {"ok": False}]
    with pytest.raises(BlockingIOError):
        _guard(conn, TARGET)


def test_unrelated_database_or_orphaned_objects_block_publication(tmp_path):
    revision = generate(tmp_path / "run")["revisions"]["A"]
    conn, client = Mock(), Mock()
    cursor = Mock()
    conn.execute.return_value = cursor
    cursor.fetchall.return_value = [{"source": "form_adv"}]
    with pytest.raises(ValueError, match="archive history"):
        _check_state(conn, client, TARGET, tmp_path, [revision])
    empty = Mock()
    empty.fetchall.return_value = []
    conn.execute.side_effect = [empty, empty, iter([])]
    client.get_paginator.return_value.paginate.return_value = [{"Contents": [{"Key": "orphan"}]}]
    with pytest.raises(ValueError, match="objects"):
        _check_state(conn, client, TARGET, tmp_path, [revision])
    client.upload_file.assert_not_called()
