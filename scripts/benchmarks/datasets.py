"""Generate one reproducible, local-only warehouse benchmark scenario."""
import argparse
import json
from hashlib import sha256
from pathlib import Path
from random import Random

import pyarrow as pa
import pyarrow.parquet as pq

from pe_platform import ingest, manifest

PRESETS = {"tiny": (5, 100), "small": (20, 5_000), "medium": (50, 20_000), "large": (100, 50_000)}
SCENARIOS = (
    "initial", "unchanged", "identical-reissue", "small-correction", "large-correction",
    "reject-only", "column-reorder", "schema-addition", "empty", "remove", "replay",
)
_HEADERS = (
    "FilingID", "ReferenceID", "AdviserCRD", "FundName", "FundType", "Domicile",
    "GrossAssetValue", "Notes",
)


def _table(seed, name, size, change):
    rng = Random(f"{seed}/{name}")
    columns = {key: [] for key in _HEADERS}
    for i in range(size):
        if i % 29 == 28:  # Include exact duplicates in the source multiset.
            for column in columns.values():
                column.append(column[-1])
            continue
        row = (
            f"{i // 5:010}", f"{i:06}", str(rng.randrange(10000, 99999)),
            f"İzmir Partners {rng.randrange(1000):03} LP",
            rng.choice(("Private Equity", "Venture Capital", "Real Estate")),
            rng.choice(("US", "LU", "IE", "TR")), str(rng.randrange(10**6, 10**10)),
            (None, "", 'co-invest\t"sleeve"', "line\nbreak", r"\N")[i % 5],
        )
        for key, value in zip(_HEADERS, row, strict=True):
            columns[key].append(value)
    if size >= 100:
        columns["Notes"][99] = 'Series "A" capital reinvested. ' * 300
    if change in ("small-correction", "large-correction"):
        amount = columns["GrossAssetValue"]
        for i in range(1 if change == "small-correction" else size):
            amount[i] = str(int(amount[i]) + 1)
    elif change == "schema-addition":
        columns["Reporting Currency"] = ["USD"] * size
    elif change == "column-reorder":
        columns = dict(reversed(columns.items()))
    return pa.table({k: pa.array(values, pa.string()) for k, values in columns.items()})


def _write(root, record, name, count, seed, change):
    table = _table(seed, name, count, change)
    rejects = [["malformed", "missing fields"]] if change == "reject-only" else []
    entry = manifest.build_manifest(
        record, name, f"{name}.csv", table, rejects, origin="live", run_id="synthetic",
    )
    for key, value in (("_source_file", record["file_name"]), ("_source_version", record["version"])):
        table = table.append_column(key, pa.array([value] * count, pa.string()))
    path = root / entry["parquet_key"]
    path.parent.mkdir(parents=True)
    pq.write_table(table, path, compression="zstd")
    if rejects:
        reject_path = root / entry["rejects_key"]
        reject_path.parent.mkdir(parents=True)
        reject_path.write_bytes(json.dumps(rejects).encode())
    return entry


def _steps(counts, scenario, changed):
    """Expected selective writes from the scenario definition, independent of the planner."""
    suppliers = {name: 1 if count else None for name, count in counts.items()}
    yield {
        "revision": "A", "outcome": "initial", "actions": dict.fromkeys(counts, "insert"),
        "supplier_steps": suppliers.copy(), "rows_deleted": 0, "rows_copied": sum(counts.values()),
    }
    if scenario == "initial":
        return
    if scenario == "unchanged":
        yield {
            "revision": "A", "outcome": "noop", "actions": {}, "supplier_steps": suppliers,
            "rows_deleted": 0, "rows_copied": 0,
        }
        return
    action = {
        "small-correction": "replace", "large-correction": "replace", "replay": "replace",
        "schema-addition": "replace", "empty": "clear", "remove": "remove",
    }.get(scenario, "reuse")
    actions = dict.fromkeys(counts, "reuse")
    actions.update(dict.fromkeys(changed, action))
    touched = sum(counts[n] for n in changed)
    for step, revision in enumerate(("B", "A") if scenario == "replay" else ("B",), 2):
        if action != "reuse":
            suppliers.update(dict.fromkeys(changed, step if action == "replace" else None))
        yield {
            "revision": revision, "outcome": "revision" if step == 2 else "replay",
            "actions": actions.copy(), "supplier_steps": suppliers.copy(),
            "rows_deleted": touched if action != "reuse" else 0,
            "rows_copied": touched if action == "replace" else 0,
        }


def generate(destination, *, preset="tiny", scenario="initial", seed=42,
             tables=None, rows=None, sizes=None):
    """Return the dataset index and write it last in a new directory."""
    if scenario not in SCENARIOS or preset not in PRESETS or type(seed) is not int:
        raise ValueError("Invalid scenario, preset or seed")
    if sizes is None:
        n, size = PRESETS[preset]
        n = n if tables is None else tables
        if type(n) is not int or n <= 0:
            raise ValueError("Expected a positive table count")
        sizes = [size if rows is None else rows] * n
    elif tables is not None or rows is not None:
        raise ValueError("Use sizes alone for uneven tables")
    if not sizes or any(type(size) is not int or size < 0 for size in sizes):
        raise ValueError("Supply nonnegative integer sizes")
    counts = {f"private_fund_{i:03}": size for i, size in enumerate(sizes, 1)}
    populated = [name for name in counts if counts[name]]
    if not populated and scenario not in ("initial", "unchanged", "identical-reissue"):
        raise ValueError("This scenario requires a populated table")
    if scenario == "remove" and len(counts) < 2:
        raise ValueError("Removal must leave a nonempty inventory")
    affected = (3 * len(populated) + 3) // 4 if scenario == "large-correction" else 1
    changed = populated[:affected]
    if scenario == "reject-only" and ingest.too_many_rejects(1, counts[changed[0]]):
        raise ValueError("One reject would trip the ingestion gate")
    config = {"format_version": 1, "seed": seed, "counts": counts}
    identity = sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()[:16]
    source = f"synthetic_{identity}"
    steps = list(_steps(counts, scenario, changed))
    root = Path(destination)
    root.mkdir(parents=True)
    revisions = {}
    for label in dict.fromkeys(step["revision"] for step in steps):
        variant = "small-correction" if scenario == "replay" else scenario
        record = {
            "source": source, "period": "2026-01", "file_name": "synthetic.zip",
            "version": "baseline" if label == "A" else variant,
        }
        entries = {}
        for name, count in counts.items():
            change = variant if label == "B" and name in changed else None
            if change != "remove":
                size = 0 if change == "empty" else count
                entries[name] = _write(root, record, name, size, seed, change)
        revisions[label] = {
            **record, "tables": entries, "bronze_table_count": len(entries),
            "bronze_rows": sum(e["row_count"] for e in entries.values()),
            "rejected_rows": sum(e["rejected_rows"] for e in entries.values()),
        }
    index = {**config, "scenario": scenario, "revisions": revisions, "steps": steps}
    (root / "dataset.json").write_bytes(json.dumps(index, sort_keys=True, indent=2).encode())
    return index


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--preset", choices=PRESETS, default="tiny")
    parser.add_argument("--scenario", choices=SCENARIOS, default="initial")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--tables", type=int)
    parser.add_argument("--rows", type=int)
    parser.add_argument("--sizes", type=int, nargs="+")
    args = parser.parse_args()
    result = generate(**vars(args))
    print(json.dumps({"scenario": result["scenario"], "steps": len(result["steps"]),
                      "index": str(args.destination / "dataset.json")}))
