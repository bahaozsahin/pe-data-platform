from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pe_platform import manifest, storage
from pe_platform.warehouse.inputs import InputError, prepare_inputs
from pe_platform.warehouse.planner import ActionReason, LoadAction, LoadPlan, Revision, TableAction
from pe_platform.warehouse.schema import SchemaIssue, SchemaPlan

REV = Revision("one / İ.zip", "v+2")
ROWS = pa.table({"id": ["007", None, "007"], "name": ["İpek\t\n", "", "İpek\t\n"]})
EMPTY = ROWS.slice(0, 0)


def action(name, kind=LoadAction.INSERT, rows=ROWS):
    entry = manifest.build_manifest(
        {"source": "form_adv", "period": "2026-01",
         "file_name": REV.file_name, "version": REV.version},
        name, "member.csv", rows, [], origin="live", run_id="run",
    )
    return TableAction(
        name, kind, ActionReason.INITIAL_LOAD, 0, len(rows), None,
        entry["parquet_key"], tuple(rows.column_names), 1, entry["content_sha256"],
    )


def plan(*actions):
    return LoadPlan("form_adv", "2026-01", REV, None, None, "initial" if actions else "noop",
                    actions, SchemaPlan(len(actions), (), (), ()))


def parquet(rows):
    for name, value in (("_source_file", REV.file_name), ("_source_version", REV.version)):
        rows = rows.append_column(name, pa.array([value] * len(rows), pa.string()))
    return rows


@pytest.fixture
def lake(monkeypatch):
    objects, paths = {}, []

    def download(bucket, key, path):
        assert bucket == "lake"
        paths.append(Path(path))
        data = objects[key]
        if isinstance(data, bytes):
            Path(path).write_bytes(data)
        else:
            pq.write_table(data, path, row_group_size=1)

    client = Mock(download_file=Mock(side_effect=download))
    monkeypatch.setattr(storage, "s3_client", lambda: client)
    monkeypatch.setattr(storage, "bucket", lambda: "lake")
    yield objects, paths
    assert all(not path.parent.exists() for path in paths)
    if paths:
        assert client.close.called


def test_only_required_objects_survive_until_context_exit(lake):
    objects, paths = lake
    new = action("../new")
    changed = action("changed", LoadAction.REPLACE)
    empty = action("empty", rows=EMPTY)
    clear = action("clear", LoadAction.CLEAR, EMPTY)
    for item in (new, changed, empty, clear):
        objects[item.parquet_key] = parquet(ROWS if item.expected_rows else EMPTY)
    request = plan(new, action("same", LoadAction.REUSE), changed, empty, clear,
                   action("gone", LoadAction.REMOVE))
    with prepare_inputs(request) as result:
        assert result.plan == request
        assert list(result.files) == ["../new", "changed", "empty", "clear"]
        assert len(paths) == 4 and len({p.parent for p in paths}) == 1
        assert result.parquet_bytes == sum(p.stat().st_size for p in paths) > 0
        assert result.download_seconds >= 0 and result.validation_seconds >= 0
        for name, path in result.files.items():
            assert pq.read_table(path).equals(parquet(EMPTY if name in ("empty", "clear") else ROWS))


def test_no_lake_calls_for_skips_or_invalid_metadata(monkeypatch):
    monkeypatch.setattr(storage, "s3_client", lambda: pytest.fail("unexpected lake access"))
    same = action("same", LoadAction.REUSE)
    gone = replace(action("gone", LoadAction.REMOVE), checksum_version=None, parquet_key=None)
    for request in (plan(), plan(same, gone)):
        with prepare_inputs(request) as result:
            assert not result.files and result.parquet_bytes == 0
    first = action("first")
    for invalid in (replace(same, checksum_version=2), replace(first, checksum_version=None)):
        with pytest.raises(InputError), prepare_inputs(plan(first, invalid)):
            pytest.fail("invalid plan yielded inputs")
    empty = plan(action("empty", rows=EMPTY))
    other = replace(empty, incoming_revision=Revision(REV.file_name, "other"))
    with pytest.raises(InputError, match="revision key"), prepare_inputs(other):
        pytest.fail("accepted another revision's empty file")
    issue = SchemaIssue("column_drift", "empty", "id", "text", "integer")
    blocked = replace(empty, schema=replace(empty.schema, issues=(issue,)))
    with pytest.raises(InputError, match="Blocked"), prepare_inputs(blocked):
        pytest.fail("accepted blocked schema")


def test_rebind_requires_the_exact_validated_input(lake):
    objects, paths = lake
    item = action("fund")
    objects[item.parquet_key] = parquet(ROWS)
    with prepare_inputs(plan(item)) as prepared:
        for changes in ({"content_sha256": "different"}, {"expected_rows": 2},
                        {"column_names": ("name", "id")}):
            assert prepared.for_plan(plan(replace(item, **changes))) is None
        assert prepared.for_plan(plan(item, action("extra"))) is None
        assert prepared.for_plan(replace(plan(item), period="other")) is None
        assert not prepared.for_plan(plan()).files
        assert len(paths) == 1


@pytest.mark.parametrize("bad,error", [
    (b"not parquet", "unreadable"),
    (parquet(ROWS.slice(0, 2)), "expected 3 rows"),
    (parquet(ROWS.take([0, 1, 1])), "checksum"),
    (parquet(ROWS.select(["name", "id"])), "ordered text"),
    (parquet(ROWS).drop(["_source_version"]), "ordered text"),
    (parquet(ROWS).append_column("_period", pa.array(["x"] * 3)), "ordered text"),
    (parquet(ROWS).set_column(0, "id", pa.array([7, None, 7])), "ordered text"),
    (parquet(ROWS).set_column(2, "_source_file", pa.array([REV.file_name] * 2 + [None])),
     "_source_file"),
    (parquet(ROWS).set_column(3, "_source_version", pa.array([REV.version] * 2 + ["v1"])),
     "_source_version"),
])
def test_bad_second_file_aborts_entire_set(lake, bad, error):
    objects, paths = lake
    first, second = action("first"), action("second")
    objects.update({first.parquet_key: parquet(ROWS), second.parquet_key: bad})
    with pytest.raises(InputError, match=f"second: .*{error}"), prepare_inputs(plan(first, second)):
        pytest.fail("partial inputs escaped")
    assert len(paths) == 2


def test_nul_fails_even_with_matching_digest(lake):
    rows = pa.table({"id": ["a\0b"]})
    item = action("nul", rows=rows)
    lake[0][item.parquet_key] = parquet(rows)
    with pytest.raises(InputError, match="NUL"), prepare_inputs(plan(item)):
        pytest.fail("PostgreSQL cannot store NUL")


def test_download_and_consumer_failures_clean_up(lake):
    objects, _ = lake
    item = action("missing")
    with pytest.raises(KeyError) as error, prepare_inputs(plan(item)):
        pytest.fail("missing object")
    assert item.parquet_key in error.value.__notes__[0]
    objects[item.parquet_key] = parquet(ROWS)
    with pytest.raises(RuntimeError, match="writer"), prepare_inputs(plan(item)):
        raise RuntimeError("writer failed")
