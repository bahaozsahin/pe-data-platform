import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[1]
EXPORT = ROOT / "docker/superset/dashboards"


def load(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.mark.skipif(not EXPORT.exists(), reason="docker/ is not part of the Dagster image")
def test_export_has_no_password_and_uses_mart_columns():
    (database,) = (EXPORT / "databases").glob("*.yaml")
    assert load(database)["sqlalchemy_uri"] == "postgresql+psycopg2://bi_reader@postgres:5432/warehouse"

    def mart(name):
        return (ROOT / f"dbt/models/marts/{name}.sql").read_text(encoding="utf-8")

    datasets = [load(p) for p in (EXPORT / "datasets/warehouse").glob("*.yaml")]
    assert datasets
    for dataset in datasets:
        sql = dataset["sql"]
        source = sql or mart(dataset["table_name"])
        assert not [c["column_name"] for c in dataset["columns"]
                    if not c["expression"] and c["column_name"] not in source]
        # A dataset with its own SQL must also use columns that the marts have.
        tables = {alias: mart(name) for name, alias in re.findall(r"marts\.(\w+) (\w+)", sql or "")}
        assert not [f"{alias}.{column}" for alias, column in re.findall(r"\b([a-z])\.(\w+)", sql or "")
                    if column not in tables[alias]]

    metrics = {d["uuid"]: {m["metric_name"] for m in d["metrics"]} for d in datasets}
    charts = list((EXPORT / "charts").glob("*.yaml"))
    assert charts
    for path in charts:
        chart = load(path)
        params = chart["params"]
        used = {*params.get("metrics", []), params.get("metric"), params.get("timeseries_limit_metric")}
        assert used - {None} <= metrics[chart["dataset_uuid"]], path.name
