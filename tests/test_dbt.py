import json
import os
import shutil
import subprocess
from pathlib import Path

import dagster as dg
import pytest
from psycopg import sql

from pe_platform.assets import dbt
from pe_platform.definitions import defs

PROJECT = Path(__file__).parents[1] / "dbt"
NOTICE, AMENDMENT = "0000000001-25-000001", "0000000001-25-000002"
SUBMISSION = {"FILE_NUM": "021-000001    ", "FILING_DATE": "02-JAN-2025", "SIC_CODE": "",
              "SUBMISSIONTYPE": "D", "TESTORLIVE": "LIVE"}
ISSUER = {"ISSUER_SEQ_KEY": "101", "IS_PRIMARYISSUER_FLAG": "YES", "CIK": "1234567",
          "ENTITYNAME": "Fund", "ENTITYTYPE": "Corporation", "ENTITYTYPEOTHERDESC": "",
          "JURISDICTIONOFINC": "DELAWARE", "CITY": "X", "STATEORCOUNTRY": "NY",
          "STATEORCOUNTRYDESCRIPTION": "NEW YORK", "YEAROFINC_TIMESPAN_CHOICE": "overFiveYears",
          "YEAROFINC_VALUE_ENTERED": ""}
OFFERING = {"ISAMENDMENT": "false", "PREVIOUSACCESSIONNUMBER": "",
            "INDUSTRYGROUPTYPE": "Pooled Investment Fund", "INVESTMENTFUNDTYPE": "Hedge Fund",
            "IS40ACT": "false", "REVENUERANGE": "", "AGGREGATENETASSETVALUERANGE": "",
            "FEDERALEXEMPTIONS_ITEMS_LIST": "06b", "SALE_DATE": "2025-01-02", "YETTOOCCUR": "",
            "ISEQUITYTYPE": "", "ISDEBTTYPE": "", "ISPOOLEDINVESTMENTFUNDTYPE": "true",
            "MORETHANONEYEAR": "false", "MINIMUMINVESTMENTACCEPTED": "0",
            "TOTALOFFERINGAMOUNT": "Indefinite", "TOTALAMOUNTSOLD": "100",
            "TOTALREMAINING": "Indefinite", "HASNONACCREDITEDINVESTORS": "false",
            "TOTALNUMBERALREADYINVESTED": "1"}
# One new notice with two issuers, then an amendment that restates the amount sold.
BRONZE = {
    "formdsubmission": [
        SUBMISSION | {"ACCESSIONNUMBER": NOTICE},
        SUBMISSION | {"ACCESSIONNUMBER": AMENDMENT, "SUBMISSIONTYPE": "D/A"},
    ],
    "issuers": [
        ISSUER | {"ACCESSIONNUMBER": NOTICE},
        ISSUER | {"ACCESSIONNUMBER": NOTICE, "ISSUER_SEQ_KEY": "102",
                  "IS_PRIMARYISSUER_FLAG": "NO"},
        ISSUER | {"ACCESSIONNUMBER": AMENDMENT},
    ],
    "offering": [
        OFFERING | {"ACCESSIONNUMBER": NOTICE},
        OFFERING | {"ACCESSIONNUMBER": AMENDMENT, "ISAMENDMENT": "true",
                    "PREVIOUSACCESSIONNUMBER": NOTICE, "TOTALAMOUNTSOLD": "150"},
    ],
}


@pytest.fixture
def warehouse(connect):
    with connect() as conn:
        for table, rows in BRONZE.items():
            rows = [r | {"_source_file": "f", "_source_version": "A", "_period": "2025-Q1"}
                    for r in rows]
            name = sql.Identifier("bronze", f"form_d__{table}")
            columns = [sql.Identifier(c) for c in rows[0]]
            conn.execute(sql.SQL("CREATE TABLE {} ({})").format(
                name, sql.SQL(", ").join(sql.SQL("{} text").format(c) for c in columns)))
            for row in rows:
                conn.execute(sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                    name, sql.SQL(", ").join(columns),
                    sql.SQL(", ").join(sql.Literal(row[k]) for k in rows[0])))
    yield connect
    with connect() as conn:
        for table in BRONZE:
            conn.execute(sql.SQL("DROP TABLE {} CASCADE").format(
                sql.Identifier("bronze", f"form_d__{table}")))
        for model in [*dbt.FORM_D_MODELS, "probe"]:
            conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(
                sql.Identifier("staging", model)))


@pytest.fixture
def build(tmp_path):
    """Run the project like Dagster does. Return the nodes that did not pass."""
    project, target = tmp_path / "dbt", tmp_path / "target"
    shutil.copytree(PROJECT, project, ignore=shutil.ignore_patterns("target", "logs"))
    # Stands in for a mart, to show that a failed test stops the models behind it.
    (project / "models/staging/probe.sql").write_text("select * from {{ ref('stg_form_d__issuers') }}")
    return lambda: run_dbt(project, target)


def run_dbt(project, target):
    run = subprocess.run(
        ["dbt", "build", "--project-dir", project, "--profiles-dir", project,
         "--target-path", target, "--log-path", target],
        env=os.environ | {"WAREHOUSE_HOST": os.environ["PUBLICATION_TEST_HOST"],
                          "WAREHOUSE_DB": "publication_test"},
        capture_output=True, text=True, check=False,
    )
    results = json.loads((target / "run_results.json").read_text())["results"]
    bad = {r["unique_id"].split(".")[2]: r["status"] for r in results
           if r["status"] not in ("success", "pass")}
    assert (run.returncode == 0) == (not bad), run.stdout
    return bad


def test_models_depend_on_the_postgres_load():
    graph = defs.resolve_job_def("dbt_job").asset_layer.asset_graph
    for model in dbt.FORM_D_MODELS:
        asset = graph.get(dg.AssetKey(model))
        assert asset.parent_keys == {dg.AssetKey("pg_bronze_form_d")}


def test_profile_warns_about_late_periods_and_jumps():
    def period(name, rows, nulls):
        return {"period": name, "rows": rows, "null_percent": {"sic_code": nulls}}

    before = period("2026-Q1", 100, 50.0)
    assert dbt.unusual([before, period("2026-Q2", 125, 60.0)], "2026-Q2") == []
    assert dbt.unusual([before, period("2026-Q2", 74, 60.1)], "2026-Q3") == [
        "2026-Q3 is late, the newest period is 2026-Q2",
        "2026-Q2: rows changed by -26%",
        "2026-Q2: nulls in sic_code went from 50.0% to 60.1%",
    ]
    assert dbt.unusual([before], "2026-Q1") == []
    assert dbt.unusual([], "2026-Q1") == ["no rows"]


def test_build_passes_then_names_the_broken_rule(warehouse, build):
    assert build() == {}
    # The fixture stops at 2025-Q1. That warns and does not fail the run.
    job = dg.define_asset_job("job", dg.AssetSelection.checks(dbt.form_d_source_periods))
    run = dg.Definitions(asset_checks=dbt.checks, jobs=[job]).resolve_job_def("job")
    run = run.execute_in_process()
    assert run.success
    result = {c.asset_key.path[-1]: c for c in run.get_asset_check_evaluations()}[
        "stg_form_d__issuers"]
    assert (result.passed, result.severity) == (False, dg.AssetCheckSeverity.WARN)
    assert result.metadata["rows"].value == {"2025-Q1": 3}
    assert result.metadata["null_percent"].value["2025-Q1"]["incorporation_year"] == 100
    assert result.metadata["null_percent"].value["2025-Q1"]["cik"] == 0
    with warehouse() as conn:
        filings = conn.execute("""
            SELECT submission_type, total_amount_sold, cik, file_number
            FROM staging.stg_form_d__submissions
            JOIN staging.stg_form_d__offerings USING (accession_number)
            JOIN staging.stg_form_d__issuers USING (accession_number)
            WHERE is_primary_issuer ORDER BY accession_number""").fetchall()
        assert [tuple(f.values()) for f in filings] == [
            ("D", 100, "0001234567", "021-000001"), ("D/A", 150, "0001234567", "021-000001"),
        ]
        conn.execute("""UPDATE bronze.form_d__issuers SET "ISSUER_SEQ_KEY" = '101',
                        "IS_PRIMARYISSUER_FLAG" = 'YES'""")
        conn.execute("""UPDATE bronze.form_d__offering SET "TOTALAMOUNTSOLD" = 'unknown'""")
    bad = build()
    assert bad["form_d_issuer_key_is_unique"] == "fail"
    assert bad["form_d_one_primary_issuer_per_filing"] == "fail"
    assert bad["probe"] == "skipped"
    # Text that is not a number stops the model. The previous table stays.
    assert bad["stg_form_d__offerings"] == "error"
    assert bad["form_d_rows_match_bronze"] == "skipped"
    with warehouse() as conn:
        sold = conn.execute("SELECT sum(total_amount_sold) s FROM staging.stg_form_d__offerings")
        assert sold.fetchone()["s"] == 250
        conn.execute("""UPDATE bronze.form_d__issuers SET "ISSUER_SEQ_KEY" = '102',
                        "IS_PRIMARYISSUER_FLAG" = 'NO' WHERE ctid = (
                            SELECT min(ctid) FROM bronze.form_d__issuers
                            WHERE "ACCESSIONNUMBER" = %s)""", (NOTICE,))
        conn.execute("""UPDATE bronze.form_d__offering SET "TOTALAMOUNTSOLD" = '100'""")
    assert build() == {}
