"""Print a metadata-only load preview as JSON."""
import argparse
import json
from collections import Counter
from dataclasses import asdict

from pe_platform.warehouse.planner import LoadAction, LoadPlan, PlanningError, Revision, dry_run


def report(plan: LoadPlan) -> dict:
    counts = Counter(a.action for a in plan.actions)
    expected = sum(a.expected_rows for a in plan.actions)
    baseline = expected + sum(a.previous_rows for a in plan.actions)
    writes = plan.estimated_deletes + plan.estimated_copies
    return {
        "source": plan.source, "period": plan.period, "outcome": plan.outcome,
        "incoming": asdict(plan.incoming_revision),
        "warehouse": asdict(plan.warehouse_revision) if plan.warehouse_revision else None,
        "warehouse_load_id": plan.warehouse_load_id,
        "action_counts": {k: counts[k] for k in LoadAction},
        "rows_to_verify": expected, "rows_to_reuse": expected - plan.estimated_copies,
        "estimated_deletes": plan.estimated_deletes, "estimated_copies": plan.estimated_copies,
        "write_reduction_pct": round(100 * (baseline - writes) / baseline, 2) if baseline else None,
        "tables": [
            {"table": a.table_name, "action": a.action, "reason": a.reason,
             "previous_rows": a.previous_rows, "expected_rows": a.expected_rows,
             "estimated_deletes": a.estimated_deletes, "estimated_copies": a.estimated_copies,
             "physical_load_id": a.physical_load_id}
            for a in plan.actions
        ],
    }


def main():
    parser = argparse.ArgumentParser(prog="python -m pe_platform.warehouse", description=__doc__)
    parser.add_argument("source")
    parser.add_argument("period")
    parser.add_argument("--replay", nargs=2, metavar=("FILE", "VERSION"))
    args = parser.parse_args()
    try:
        target = Revision(*args.replay) if args.replay else None
        plan = dry_run(args.source, args.period, replay=target)
    except PlanningError as exc:
        parser.error(str(exc))
    print(json.dumps(report(plan), indent=2))


if __name__ == "__main__":
    main()
