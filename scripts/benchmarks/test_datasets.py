import json
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from datasets import PRESETS, SCENARIOS, generate

from pe_platform import manifest

FUND = "private_fund_001"


def _read(root, entry):
    with pq.ParquetFile(root / entry["parquet_key"]) as parquet:
        return parquet.read()


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_roundtrip_and_independent_expected_writes(tmp_path, scenario):
    root = tmp_path / scenario
    data = generate(root, scenario=scenario, tables=4, rows=30)
    assert data == json.loads((root / "dataset.json").read_text())
    revisions = data["revisions"]
    starting = revisions["A"]["tables"]
    assert len(starting) == 4
    for revision in revisions.values():
        for name, entry in revision["tables"].items():
            table = _read(root, entry)
            assert table.column_names == [*entry["column_names"], "_source_file", "_source_version"]
            assert all(t == pa.string() for t in table.schema.types)
            assert table.num_rows == entry["row_count"]
            assert manifest.content_sha256(table) == entry["content_sha256"]
            assert table["_source_file"].to_pylist() == [revision["file_name"]] * table.num_rows
            assert table["_source_version"].to_pylist() == [revision["version"]] * table.num_rows
            assert entry["checksum_version"] == manifest.CHECKSUM_VERSION
            if entry["rejects_key"]:
                bad = json.loads((root / entry["rejects_key"]).read_text())
                assert manifest.rejects_sha256(bad) == entry["rejects_sha256"]
                assert entry["rejected_rows"] == len(bad) == 1
                assert scenario == "reject-only" and name == FUND

    initial, *later = data["steps"]
    assert initial["rows_copied"] == 120 and initial["rows_deleted"] == 0
    assert initial["actions"] == dict.fromkeys(starting, "insert")
    if scenario in ("initial", "unchanged"):
        assert len(revisions) == 1
        if scenario == "unchanged":
            assert later[0]["actions"] == {} and later[0]["outcome"] == "noop"
        else:
            assert not later
        return
    step = later[0]
    after = revisions["B"]["tables"]
    assert revisions["B"]["rejected_rows"] == int(scenario == "reject-only")
    touched = [n for n in starting if n not in after or
               starting[n]["content_sha256"] != after[n]["content_sha256"]]
    if scenario == "large-correction":
        assert len(touched) == 3
    elif scenario in ("small-correction", "schema-addition", "empty", "remove", "replay"):
        assert touched == [FUND]
    else:
        assert not touched
    assert step["rows_deleted"] == len(touched) * 30
    assert step["rows_copied"] == sum(after[n]["row_count"] for n in touched if n in after)
    actions = Counter(step["actions"].values())
    assert actions["reuse"] == 4 - len(touched)
    assert (actions["clear"], actions["remove"]) == (int(scenario == "empty"), int(scenario == "remove"))
    for name in starting:
        actual = step["supplier_steps"][name]
        if name not in after or not after[name]["row_count"]:
            assert actual is None
        else:
            assert actual == (2 if name in touched else 1)
    before = _read(root, starting[FUND])
    assert before.slice(27, 1).equals(before.slice(28, 1))
    assert before["Notes"].slice(0, 2).to_pylist() == [None, ""]
    assert before["Notes"].slice(2, 3).to_pylist() == ['co-invest\t"sleeve"', "line\nbreak", r"\N"]
    assert before["FilingID"][0].as_py() == "0000000000"
    assert before["FundName"][0].as_py().startswith("İzmir")
    if scenario == "small-correction":
        updated = _read(root, after[FUND])
        assert sum(a != b for col in starting[FUND]["column_names"]
                   for a, b in zip(before[col], updated[col], strict=True)) == 1
    if scenario == "schema-addition":
        assert after[FUND]["column_names"] == starting[FUND]["column_names"] + ["Reporting Currency"]
    if scenario == "column-reorder":
        assert after[FUND]["column_names"] == starting[FUND]["column_names"][::-1]
    if scenario == "replay":
        replay = later[1]
        assert replay["revision"] == "A" and replay["outcome"] == "replay"
        assert replay["actions"][FUND] == "replace" and replay["supplier_steps"][FUND] == 3
        assert Counter(replay["supplier_steps"].values()) == {1: 3, 3: 1}


def test_reproducibility_and_uneven_sizes(tmp_path):
    assert PRESETS == {"tiny": (5, 100), "small": (20, 5000), "medium": (50, 20000),
                       "large": (100, 50000)}
    sizes = [0, 100, 777]
    a = generate(tmp_path / "a", scenario="empty", sizes=sizes)
    repeat = generate(tmp_path / "repeat", scenario="empty", sizes=sizes)
    assert a == repeat
    for name in ("private_fund_002", "private_fund_003"):
        table = _read(tmp_path / "a", a["revisions"]["A"]["tables"][name])
        assert sum(len(note or "") > 8192 for note in table["Notes"].to_pylist()) == 1
    for path in (tmp_path / "a").rglob("*"):
        if path.is_file():
            other = tmp_path / "repeat" / path.relative_to(tmp_path / "a")
            assert path.read_bytes() == other.read_bytes()
    assert a["steps"][1]["supplier_steps"] == {FUND: None, "private_fund_002": None,
                                              "private_fund_003": 1}
    assert a["revisions"]["A"] == generate(tmp_path / "b", sizes=sizes)["revisions"]["A"]
    changed = generate(tmp_path / "c", sizes=sizes, seed=99)
    assert changed["revisions"]["A"]["source"] != a["revisions"]["A"]["source"]
    with pytest.raises(FileExistsError):
        generate(tmp_path / "a", sizes=sizes)


def test_empty_inventory_and_reject_gate_boundary(tmp_path):
    empty = generate(tmp_path / "empty", tables=2, rows=0)
    assert empty["revisions"]["A"]["bronze_rows"] == 0
    assert empty["revisions"]["A"]["bronze_table_count"] == 2
    assert set(empty["steps"][0]["supplier_steps"].values()) == {None}
    rejected = generate(tmp_path / "accepted", scenario="reject-only", sizes=[0, 2])
    assert rejected["revisions"]["B"]["rejected_rows"] == 1
    assert set(rejected["steps"][1]["actions"].values()) == {"reuse"}


@pytest.mark.parametrize("options", [
    {"sizes": [-1]}, {"sizes": [0], "rows": 1}, {"scenario": "remove", "tables": 1},
    {"scenario": "small-correction", "rows": 0}, {"scenario": "reject-only", "rows": 1},
])
def test_reject_invalid_input_before_creating_output(tmp_path, options):
    with pytest.raises(ValueError):
        generate(tmp_path / "out", **options)
    assert not (tmp_path / "out").exists()
