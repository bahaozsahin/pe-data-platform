from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest

from pe_platform import storage
from pe_platform.warehouse import compare
from pe_platform.warehouse.planner import PlanningError


def offerings(*rows, **extra):
    columns = {"ACCESSIONNUMBER": [r[0] for r in rows], "TOTALAMOUNTSOLD": [r[1] for r in rows]}
    return {"offering": pa.table(columns | {c: [v] * len(rows) for c, v in extra.items()}),
            "signatures": pa.table({"NAME": [str(rows)]})}


@pytest.fixture
def publish(delivery, monkeypatch):
    def publish(version, tables):
        plan = delivery(version, tables, prepare=False)
        monkeypatch.setitem(compare.KEYS, plan.source, compare.KEYS["form_d"])
        return plan.source

    return publish


def test_reports_corrections_apart_from_amendments(publish):
    source = publish("A", offerings(("notice", "100"), ("gone", "5"), ("same", "7")))
    with pytest.raises(PlanningError, match="no earlier revision"):
        compare.compare_period(source, "01")
    # The notice is corrected in place. An amendment is a filing of its own.
    publish("B", offerings(("same", "7"), ("notice", "120"), ("amendment", "150"), NEW="x"))
    report = compare.compare_period(source, "01")
    assert (report["previous"]["version"], report["current"]["version"]) == ("A", "B")
    assert report["previous"]["observed_at"] < report["current"]["observed_at"]
    assert report["tables"]["offering"] == {
        "added_columns": ["NEW"], "removed_columns": [],
        "inserted": [{"ACCESSIONNUMBER": "amendment"}],
        "deleted": [{"ACCESSIONNUMBER": "gone"}],
        "changed": [{"key": {"ACCESSIONNUMBER": "notice"},
                     "fields": {"TOTALAMOUNTSOLD": {"old": "100", "new": "120"}}}],
    }
    assert report["summary"] == {"offering": {"inserted": 1, "deleted": 1, "changed": 1}}
    assert report["not_compared"] == {"signatures": "changed"}
    publish("C", offerings(("same", "7"), ("notice", "120"), ("amendment", "150"), NEW="x"))
    assert compare.compare_period(source, "01")["tables"] == {}
    assert compare.compare_period(source, "01", "B") == report
    with pytest.raises(PlanningError, match="No such revision"):
        compare.compare_period(source, "01", "Z")


def test_rejects_a_key_that_is_not_unique(publish):
    publish("A", offerings(("a", "1")))
    source = publish("B", offerings(("a", "1"), ("a", "2")))
    with pytest.raises(PlanningError, match="not unique"):
        compare.compare_period(source, "01")


def test_names_a_damaged_file(publish, monkeypatch):
    publish("A", offerings(("a", "1")))
    source = publish("B", offerings(("a", "2")))
    client = Mock(download_file=lambda bucket, key, path: Path(path).write_bytes(b"broken"))
    monkeypatch.setattr(storage, "s3_client", lambda: client)
    with pytest.raises(PlanningError, match="Unreadable file bronze/.*version=A"):
        compare.compare_period(source, "01")
