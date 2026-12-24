from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import baseline
import pytest
from datasets import SCENARIOS, generate

from pe_platform.warehouse.planner import Revision


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_stop_before_workload_and_resume(monkeypatch, tmp_path, scenario):
    data = generate(tmp_path / "input", scenario=scenario, sizes=[2, 3, 4])
    revisions = data["revisions"]
    publications, loads = [], []

    def register(label):
        if label in publications:
            return False
        publications.append(label)
        dest.count += 1
        return True

    def plan(conn, source, period, replay=None):
        if loads == publications == ["A"] and "B" in revisions:
            return SimpleNamespace(outcome="noop", schema=SimpleNamespace(
                status="ready", retained_columns=(),
            ))
        rev = revisions[publications[-1]]
        target = replay or Revision(rev["file_name"], rev["version"])
        assert bool(replay) == (scenario == "replay" and len(loads) == 2)
        step = data["steps"][len(loads)]
        changes = ["create_table"] * 3 if not loads else []
        if loads and scenario == "schema-addition":
            changes = ["add_column"]
        return SimpleNamespace(
            incoming_revision=target, outcome=step["outcome"],
            actions=[SimpleNamespace(table_name=k, action=v) for k, v in step["actions"].items()],
            estimated_copies=step["rows_copied"], estimated_deletes=step["rows_deleted"],
            schema=SimpleNamespace(issues=(), retained_columns=(),
                                   actions=[SimpleNamespace(change_type=k) for k in changes]),
        )

    def load(*args):
        loads.append(publications[-1])
        return SimpleNamespace(outcome=data["steps"][len(loads)-1]["outcome"], load_id=1,
                               elapsed_ms=1)

    dest = SimpleNamespace(count=0, index=data, register=register, conn=None)
    monkeypatch.setattr(baseline, "destination", lambda *_: nullcontext(dest))
    monkeypatch.setattr(baseline, "_history", lambda *_: len(loads))
    monkeypatch.setattr(baseline, "_physical", lambda *_: None)
    monkeypatch.setattr(baseline, "plan_load", plan)
    monkeypatch.setattr(baseline, "manage_load", load)
    register("A")  # Interrupted after publication, before the first load.
    if scenario == "replay":
        load()  # Interrupted after A, before B was published.
    report = baseline.prepare("input", "target")
    assert publications == list(revisions)
    assert loads == [step["revision"] for step in data["steps"][:-1]]
    assert report["pending_revision"] == data["steps"][-1]["revision"]
    assert report["warehouse_revision"] == (loads[-1] if loads else None)
    again = baseline.prepare("input", "target")
    assert again["status"] == "unchanged" and not again["published"] and not again["loaded"]


def test_drift_before_b_refuses_publication(monkeypatch, tmp_path):
    data = generate(tmp_path / "input", scenario="schema-addition", sizes=[1])
    dest = SimpleNamespace(count=1, index=data, register=Mock(), conn=None)
    monkeypatch.setattr(baseline, "destination", lambda *_: nullcontext(dest))
    monkeypatch.setattr(baseline, "_history", lambda *_: 1)
    monkeypatch.setattr(baseline, "_physical", lambda *_: None)
    drift = SimpleNamespace(outcome="noop", schema=SimpleNamespace(status="blocked"))
    monkeypatch.setattr(baseline, "plan_load", lambda *_: drift)
    with pytest.raises(ValueError, match="before B"):
        baseline.prepare("input", "target")
    dest.register.assert_not_called()


def test_progress_guard_and_original_suppliers(tmp_path):
    data = generate(tmp_path / "input", scenario="replay", sizes=[3, 0, 1])
    conn = Mock()
    rows, actions = [], []
    for step in data["steps"][:2]:
        rev = data["revisions"][step["revision"]]
        rows.append({"source": rev["source"], "file_name": rev["file_name"], "version": rev["version"],
                     "load_id": 50 + len(rows), "load_reason": step["outcome"], "tables_loaded": 3,
                     "rows_loaded": 4})
        actions.append([
            {"table_name": name, "action": action, "physical_load_id": n + 49 if n else None,
             "rows_copied": 0 if action == "reuse" else data["counts"][name],
             "rows_deleted": 3 if action == "replace" else 0}
            for name, action in step["actions"].items()
            for n in [step["supplier_steps"][name]]
        ])

    def check(records, count):
        conn.execute.return_value.fetchall.side_effect = [records, *actions]
        return baseline._history(conn, data, count)

    assert check(rows, 2) == 2
    for existing, published in [([], 2), (rows, 1), (rows + rows[:1], 2)]:
        with pytest.raises(ValueError, match="progress"):
            check(existing, published)
    actions[1][-1]["physical_load_id"] = 51
    with pytest.raises(ValueError, match="suppliers"):
        check(rows, 2)
    rows[0]["version"] = "unrelated"
    with pytest.raises(ValueError, match="history"):
        check(rows, 2)


def test_physical_drift_before_any_publication(tmp_path):
    index = generate(tmp_path / "input", scenario="replay", sizes=[3])
    conn = Mock()
    name = index["revisions"]["A"]["source"] + "__private_fund_001"
    cursor = Mock()
    cursor.fetchall.return_value = [{"n": 3, "_source_version": "wrong"}]
    conn.execute.side_effect = [iter([{"tablename": name}]), cursor]
    with pytest.raises(ValueError, match="lineage"):
        baseline._physical(conn, index, 1)
