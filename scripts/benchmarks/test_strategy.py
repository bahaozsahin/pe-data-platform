from copy import deepcopy
from types import SimpleNamespace

import pytest
import strategy
from datasets import generate

from pe_platform.warehouse import audit, load_manager
from pe_platform.warehouse.planner import LoadAction, LoadPlan, Revision, TableAction
from pe_platform.warehouse.schema import SchemaPlan


def plan(outcome, *actions):
    rows = tuple(
        TableAction(f"t{i}", action, "reason", n, n, 7 if action == "reuse" else None,
                    "key", ("x",), 1, "sha")
        for i, (action, n) in enumerate(actions)
    )
    return LoadPlan("demo", "01", Revision("jan", "B"), Revision("jan", "A"), 7, outcome, rows,
                    SchemaPlan(len(rows), (), (), ()))


def test_full_plan_rewrites_reused_tables_and_noops(monkeypatch):
    calls = []

    def planner(conn, source, period, *, replay=None):
        calls.append(replay)
        if replay is None:
            return plan("noop")
        return plan("replay", (LoadAction.REUSE, 2), (LoadAction.REUSE, 0), (LoadAction.REPLACE, 3))

    monkeypatch.setattr(strategy, "plan_load", planner)
    result = strategy.full_plan(None, "demo", "01")
    assert calls == [None, Revision("jan", "B")] and result.outcome == "replay"
    assert [a.action for a in result.actions] == ["replace", "clear", "replace"]
    assert all(a.physical_load_id is None for a in result.actions)
    assert (result.estimated_deletes, result.estimated_copies) == (5, 5)


def test_rollback_happens_after_the_audit_and_patches_are_removed(monkeypatch):
    planner, events = load_manager.plan_load, []

    def manage(source, period, run_id):
        events.append(load_manager.plan_load)
        audit.record_load("conn")
        pytest.fail("reached commit")

    def record(conn):
        events.append("audit")

    monkeypatch.setattr(audit, "record_load", record)
    monkeypatch.setattr(load_manager, "manage_load", manage)
    assert strategy.load("demo", "01", "full", rollback=True)["outcome"] == "rolled_back"
    assert events == [strategy.full_plan, "audit"]
    assert load_manager.plan_load is planner and audit.record_load is record


@pytest.fixture
def workload(tmp_path):
    index = generate(tmp_path / "data", scenario="small-correction", sizes=[2, 3])
    before = {n: [{"version": "baseline", "xmin": "10", "n": c}] for n, c in index["counts"].items()}
    return index, before


@pytest.mark.parametrize(("name", "touched"), [("selective", 2), ("full", 5)])
def test_check_accepts_only_the_expected_rewrites(workload, name, touched):
    index, before = workload
    rewritten, label = strategy.expected(index, name, False)
    assert label == "B" and sum(index["counts"][n] for n in rewritten) == touched
    after = deepcopy(before)
    for table in rewritten:
        after[table][0].update(version="small-correction", xmin="11")
    result = {"outcome": "revision", "rows_deleted": touched, "rows_copied": touched, "attempts": 1}
    strategy.check(before, after, result, index, rewritten, label)
    with pytest.raises(ValueError, match="write counts"):
        strategy.check(before, after, result | {"rows_copied": 0}, index, rewritten, label)
    with pytest.raises(ValueError, match="physical rows"):
        strategy.check(before, before, result, index, rewritten, label)


def test_check_detects_a_rewrite_with_identical_values(workload):
    index, before = workload
    after = deepcopy(before)
    after["private_fund_002"][0]["xmin"] = "11"
    rewritten, label = strategy.expected(index, "selective", True)
    assert (rewritten, label) == (set(), "A")
    result = {"outcome": "rolled_back"}
    strategy.check(before, before, result, index, rewritten, label)
    with pytest.raises(ValueError, match="private_fund_002"):
        strategy.check(before, after, result, index, rewritten, label)


def test_summary_keeps_strategies_sizes_and_rollbacks_apart():
    base = {"scenario": "s", "rows": 5, "commit": "c", "rollback": False, "strategy": "full",
            "samples": 2, "timeouts": 0, "lock_waits": 0, "transaction_ms": 1.0}
    runs = [base, base | {"transaction_ms": 9.0}, base | {"transaction_ms": 2.0},
            base | {"rows": 6}, base | {"rollback": True, "transaction_ms": None}]
    rows = [SimpleNamespace(**r) for r in strategy.summarize(runs)]
    assert [r.runs for r in rows] == [3, 1, 1] and rows[0].samples == 6
    assert rows[0].transaction_ms == [2.0, 1.0, 9.0] and not hasattr(rows[2], "transaction_ms")
