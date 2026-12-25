import json
import subprocess
import sys
from copy import deepcopy
from pathlib import Path

import compare
import pytest
from fingerprint import SETTINGS, digest


def seal(report):
    report["digests"] = {k: digest(v) for k, v in report["sections"].items()}
    report["summary"]["digest"] = digest(report["digests"])
    return report


@pytest.fixture
def report():
    return seal({
        "fingerprint_version": 1,
        "sections": {
            "dataset": {"scenario": "unchanged", "seed": 42}, "lake": {"A": {"source": "demo"}},
            "schema": {"tables": {"fund": {"index": "ix"}}, "events": []},
            "physical": {"fund": {"rows": 2, "content_sha256": "aa"}},
            "audit": [{"outcome": "initial"}], "pending": {"load": None},
        },
        "environment": {
            "target": "left", "load_ids": [7], "change_ids": [1], "run_ids": ["x"],
            "settings": [{"name": n, "setting": "1", "unit": None} for n in SETTINGS],
            "relations": [{"relname": "demo__fund", "analyzed": True,
                           "table_bytes": 8192, "index_bytes": 8192}],
        },
        "summary": {"verified": True, "scenario": "unchanged", "rows": 2, "elapsed_ms": 5},
    })


def run(tmp_path, left, right):
    paths = [tmp_path / "left.json", tmp_path / "right.json"]
    for path, data in zip(paths, (left, right), strict=True):
        path.write_text(json.dumps(data))
    return compare.compare(*map(compare.load, paths))


def peer(report):
    other = deepcopy(report)
    other["environment"].update(target="right", load_ids=[12], change_ids=[9], run_ids=["y"])
    other["summary"]["elapsed_ms"] = 99
    return other


def test_local_identity_and_timing_do_not_block_a_pair(tmp_path, report):
    result = run(tmp_path, report, peer(report))
    assert result["eligible"]
    assert result["logical_differences"] == result["environment_differences"] == []
    same = run(tmp_path, report, report)
    assert same["logically_equivalent"] and not same["separate_projects"] and not same["eligible"]


def test_logical_differences_name_each_field(tmp_path, report):
    other = peer(report)
    sections = other["sections"]
    sections["physical"]["fund"]["content_sha256"] = "bb"
    sections["audit"].append({"outcome": "revision"})
    del sections["pending"]["load"]
    sections["dataset"]["seed"] = 42.0
    result = run(tmp_path, report, seal(other))
    assert not result["eligible"] and not result["logically_equivalent"]
    assert result["performance_comparable"]
    assert result["logical_differences"] == [
        {"path": ("dataset", "seed"), "left": 42, "right": 42.0},
        {"path": ("physical", "fund", "content_sha256"), "left": "aa", "right": "bb"},
        {"path": ("audit", 1), "right": {"outcome": "revision"}},
        {"path": ("pending", "load"), "left": None},
    ]


@pytest.mark.parametrize(("group", "field", "value"), [
    ("settings", "setting", "2"), ("relations", "analyzed", False), ("relations", "table_bytes", 1),
])
def test_equivalent_data_can_still_be_an_unfair_pair(tmp_path, report, group, field, value):
    other = peer(report)
    other["environment"][group][0][field] = value
    result = run(tmp_path, report, other)
    assert result["logically_equivalent"]
    assert not result["performance_comparable"] and not result["eligible"]
    difference, = result["environment_differences"]
    assert difference["path"][0] == group and difference["path"][-1] == field


@pytest.mark.parametrize("damage", [
    lambda r: r.update(fingerprint_version=2),
    lambda r: r["sections"]["physical"]["fund"].update(content_sha256="bb"),
    lambda r: r["summary"].update(digest="0"),
    lambda r: r["sections"].pop("audit"),
    lambda r: r["summary"].update(verified=False),
    lambda r: r["summary"].update(rows=3),
    lambda r: r["summary"].update(scenario="replay"),
    lambda r: r["environment"]["settings"].pop(),
    lambda r: r["environment"].update(relations=[]),
    lambda r: r.pop("environment"),
])
def test_invalid_reports_are_refused(tmp_path, report, damage):
    damage(report)
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report))
    with pytest.raises(ValueError, match="invalid report"):
        compare.load(path)


def test_exit_codes(tmp_path, report):
    left, right, bad = (tmp_path / n for n in ("left.json", "right.json", "bad.json"))
    left.write_text(json.dumps(report))
    right.write_text(json.dumps(peer(report)))
    bad.write_text("{")

    def cli(*paths):
        script = Path(compare.__file__)
        return subprocess.run([sys.executable, script, *paths],
                              check=False, capture_output=True, text=True)

    assert cli(left, right).returncode == 0
    assert cli(left, left).returncode == 1
    refused = cli(left, bad)
    assert refused.returncode == 2 and not refused.stdout
