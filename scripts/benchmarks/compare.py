"""Compare two saved baseline reports offline, before admitting them as a benchmark pair."""
import argparse
import json
import sys
from pathlib import Path

from fingerprint import SETTINGS, VERSION, digest

SECTIONS = {"dataset", "lake", "schema", "physical", "audit", "pending"}


def load(path):
    """Accept only a complete report whose digests match its own evidence."""
    try:
        report = json.loads(path.read_bytes())
        if report["fingerprint_version"] != VERSION:
            raise ValueError("unsupported fingerprint version")
        sections, summary = report["sections"], report["summary"]
        if sections.keys() != SECTIONS or report["digests"].keys() != SECTIONS:
            raise ValueError("unexpected sections")
        for name, section in sections.items():
            if digest(section) != report["digests"][name]:
                raise ValueError(f"digest mismatch: {name}")
        if digest(report["digests"]) != summary["digest"]:
            raise ValueError("digest mismatch: summary")
        if (summary["verified"] is not True
                or summary["scenario"] != sections["dataset"]["scenario"]
                or summary["rows"] != sum(t["rows"] for t in sections["physical"].values())):
            raise ValueError("summary disagrees with its sections")
        # Key by name, so a difference points at a setting or table and not a position.
        env = report["environment"]
        settings = {s["name"]: {"setting": s["setting"], "unit": s["unit"]} for s in env["settings"]}
        relations = {r["relname"]: {k: r[k] for k in ("analyzed", "table_bytes", "index_bytes")}
                     for r in env["relations"]}
        tables = {f"{sections['lake']['A']['source']}__{name}" for name in sections["schema"]["tables"]}
        if settings.keys() != set(SETTINGS) or relations.keys() != tables or not env["target"]:
            raise ValueError("incomplete environment")
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"{path}: invalid report, {type(exc).__name__}: {exc}") from exc
    return {"digest": summary["digest"], "sections": sections, "target": env["target"],
            "environment": {"settings": settings, "relations": relations}}


def differences(left, right, path=()):
    """Yield one entry per differing field. An absent side has no key, unlike a null value."""
    if type(left) is type(right) and isinstance(left, (dict, list)):
        if isinstance(left, list):
            left, right = dict(enumerate(left)), dict(enumerate(right))
        for key in [*left, *(k for k in right if k not in left)]:
            where = (*path, key)
            if key not in right:
                yield {"path": where, "left": left[key]}
            elif key not in left:
                yield {"path": where, "right": right[key]}
            else:
                yield from differences(left[key], right[key], where)
    elif type(left) is not type(right) or left != right:
        yield {"path": path, "left": left, "right": right}


def compare(left, right):
    equivalent = left["digest"] == right["digest"]
    environment = list(differences(left["environment"], right["environment"]))
    # The first workload changes its project, so one project cannot supply both baselines.
    separate = left["target"] != right["target"]
    return {
        "eligible": equivalent and not environment and separate,
        "logically_equivalent": equivalent,
        "performance_comparable": not environment,
        "separate_projects": separate,
        "logical_differences": list(differences(left["sections"], right["sections"])),
        "environment_differences": environment,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("left", type=Path)
    parser.add_argument("right", type=Path)
    args = parser.parse_args()
    try:
        result = compare(load(args.left), load(args.right))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))
    sys.exit(not result["eligible"])
