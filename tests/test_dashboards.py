from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[1]
EXPORT = ROOT / "docker/superset/dashboards"


@pytest.mark.skipif(not EXPORT.exists(), reason="docker/ is not part of the Dagster image")
def test_export_has_no_password_and_uses_mart_columns():
    (database,) = (EXPORT / "databases").glob("*.yaml")
    uri = yaml.safe_load(database.read_text(encoding="utf-8"))["sqlalchemy_uri"]
    assert uri == "postgresql+psycopg2://bi_reader@postgres:5432/warehouse"

    (dataset,) = (EXPORT / "datasets/warehouse").glob("*.yaml")
    columns = yaml.safe_load(dataset.read_text(encoding="utf-8"))["columns"]
    mart = (ROOT / "dbt/models/marts/fct_offering.sql").read_text(encoding="utf-8")
    assert not [c["column_name"] for c in columns
                if not c["expression"] and c["column_name"] not in mart]
