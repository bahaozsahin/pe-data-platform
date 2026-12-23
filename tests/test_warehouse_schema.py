import pytest

from pe_platform.warehouse.catalog import Catalog, History
from pe_platform.warehouse.schema import period_index, plan_schema


def test_exact_headers_and_deterministic_short_index():
    headers = ('"Quoted"', "select", " Name", "name", "Name", "11.A(1)", "€" * 21)
    table = "s__" + "€" * 20
    index = period_index(table, 63)
    assert len(index.encode()) <= 63 and index.endswith("_period_ix")
    assert index != period_index(table[:-1] + "x", 63)
    inventory = {table[3:]: headers}
    plan = plan_schema("s", inventory, Catalog(63))
    assert plan == plan_schema("s", inventory, Catalog(63))
    create, key = plan.actions
    assert create.source_columns == headers and key.object_name == index
    assert period_index("t" * 53, 63) == "t" * 53 + "_period_ix"


@pytest.mark.parametrize("headers", [
    (), ("a", "a"), (" ",), ("a\0b",), ("_period",), ("ctid",), ("€" * 21 + "x",),
])
def test_invalid_headers_block_every_action(headers):
    plan = plan_schema("s", {"ok": ("id",), "bad": headers}, Catalog(63))
    assert plan.status == "blocked" and not plan.actions


def test_namespace_conflicts_and_multiple_failures():
    inventory = {"fund": ("id",), "fund_period_ix": ("id",), "a" * 61: ("id",)}
    plan = plan_schema("s", inventory, Catalog(63, relations={"s__fund": "v"}))
    assert {i.code for i in plan.issues} == {
        "identifier_too_long", "relation_collision", "untracked_table",
    }


def test_additions_omissions_and_removed_table():
    catalog = Catalog(63, relations={"s__fund": "r"}, history={"s__fund": History({"old": 1})})
    catalog.columns["s__fund"] = {
        "old": "text", "_period": "text NOT NULL",
        "_source_file": "text NOT NULL", "_source_version": "text NOT NULL",
    }
    plan = plan_schema("s", {"fund": ("z", "a")}, catalog)
    assert [a.object_name for a in plan.actions] == ["z", "a", "s__fund_period_ix"]
    assert plan.retained_columns == (("s__fund", "old"),)
    assert plan_schema("s", {"fund": None}, catalog).status == "ready"
    del catalog.columns["s__fund"]["old"]
    for headers in [None, ("old",)]:
        blocked = plan_schema("s", {"fund": headers}, catalog)
        assert not blocked.actions and blocked.issues[0].change_id == 1


def test_established_objects_cannot_be_recreated_or_silently_adopted():
    table = "s__fund"
    inventory = {"fund": ("id", "new")}
    history = History({"id": 1}, change_id=1, index="custom_index", index_id=2)
    catalog = Catalog(63, history={table: history})
    assert [i.code for i in plan_schema("s", inventory, catalog).issues] == [
        "missing_table", "index_drift",
    ]
    catalog.relations[table] = "r"
    catalog.columns[table] = {
        "id": "integer", "new": "text", "_period": "text", "_source_file": "text NOT NULL",
    }
    catalog.indexes[table] = {"custom_index": False}
    blocked = plan_schema("s", inventory, catalog)
    assert not blocked.actions
    assert {i.object_name for i in blocked.issues} == {
        "id", "new", "_period", "_source_version", "custom_index",
    }
