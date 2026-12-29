import json
import os
import subprocess
from pathlib import Path

import dagster as dg
import pytest
from psycopg import sql

from pe_platform.assets import dbt, dbt_form_adv
from pe_platform.definitions import defs

PROJECT = Path(__file__).parents[1] / "dbt"
FORM_ADV_MODELS = ["stg_form_adv__filings", "stg_form_adv__private_funds",
                   "stg_form_adv__form_d_numbers"]
FORM_ADV_MARTS = ["dim_adviser", "dim_private_fund", "fct_fund_snapshot", "bridge_fund_offering"]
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
ADVISER = {"FilingID": "1", "1E1": "100", "1D": "801-1", "1A": "Adviser LLC", "1B1": "Adviser",
           "1F1-City": "X", "1F1-State": "NY", "1F1-Country": "United States",
           "DateSubmitted": "3/28/2025"}
FUND = {"FilingID": "1", "ReferenceID": "9", "Fund ID": "805-0000000001", "Fund Name": "Fund",
        "Fund Type": "Hedge Fund", "Fund Type Other": "", "State": "Delaware",
        "Country": "United States",
        "3(c)(1) Exclusion": "N", "3(c)(7) Exclusion": "Y", "Master Fund": "N", "Feeder Fund": "N",
        "Master Fund ID": "", "Fund of Funds": "N", "Gross Asset Value": "100",
        "Minimum Investment": "0", "Owners": "5"}
FORM_D_NUMBER = {"FilingID": "1", "ReferenceID": "9", "Form D File Number": "021-000001"}
# One new notice with two issuers. A later amendment restates the amount sold under a new name.
# One adviser moves from exempt to registered in a filing that both lists contain.
BRONZE = {
    "form_adv__ia_adv_base_a": [ADVISER | {"5F2c": "500", "5A": "3"}],
    "form_adv__era_adv_base": [ADVISER],
    "form_adv__ia_schedule_d_7b1": [FUND],
    "form_adv__era_schedule_d_7b1": [FUND],
    "form_adv__ia_schedule_d_7b1a22": [FORM_D_NUMBER],
    "form_adv__era_schedule_d_7b1a22": [FORM_D_NUMBER],
    "form_d__formdsubmission": [
        SUBMISSION | {"ACCESSIONNUMBER": NOTICE},
        SUBMISSION | {"ACCESSIONNUMBER": AMENDMENT, "SUBMISSIONTYPE": "D/A",
                      "FILING_DATE": "03-FEB-2025"},
    ],
    "form_d__issuers": [
        ISSUER | {"ACCESSIONNUMBER": NOTICE},
        ISSUER | {"ACCESSIONNUMBER": NOTICE, "ISSUER_SEQ_KEY": "102",
                  "IS_PRIMARYISSUER_FLAG": "NO", "CIK": "7654321", "ENTITYNAME": "Second"},
        ISSUER | {"ACCESSIONNUMBER": AMENDMENT, "ENTITYNAME": "Fund II"},
    ],
    "form_d__offering": [
        OFFERING | {"ACCESSIONNUMBER": NOTICE},
        OFFERING | {"ACCESSIONNUMBER": AMENDMENT, "ISAMENDMENT": "true",
                    "PREVIOUSACCESSIONNUMBER": NOTICE, "TOTALAMOUNTSOLD": "150"},
    ],
}


@pytest.fixture
def warehouse(connect):
    with connect() as conn:
        for table, rows in BRONZE.items():
            period = "2025-03" if table.startswith("form_adv") else "2025-Q1"
            # The registered list was republished, the exempt list kept its older version.
            version = "B" if "__ia_" in table else "A"
            rows = [r | {"_source_file": "f", "_source_version": version, "_period": period}
                    for r in rows]
            name = sql.Identifier("bronze", table)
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
                sql.Identifier("bronze", table)))
        for model in dbt.FORM_D_MODELS + FORM_ADV_MODELS:
            conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(
                sql.Identifier("staging", model)))
        conn.execute("""DROP TABLE IF EXISTS marts.fct_filing, marts.fct_offering, marts.dim_issuer,
                        marts.dim_industry, marts.dim_exemption, marts.bridge_filing_exemption,
                        marts.fct_fund_snapshot, marts.dim_adviser, marts.dim_private_fund,
                        marts.bridge_fund_offering""")


def build(target):
    """Run the project like Dagster does. Return the nodes that did not pass, warnings included."""
    run = subprocess.run(
        ["dbt", "build", "--project-dir", PROJECT, "--profiles-dir", PROJECT,
         "--target-path", target, "--log-path", target],
        env=os.environ | {"WAREHOUSE_HOST": os.environ["PUBLICATION_TEST_HOST"],
                          "WAREHOUSE_DB": "publication_test"},
        capture_output=True, text=True, check=False,
    )
    results = json.loads((target / "run_results.json").read_text())["results"]
    bad = {r["unique_id"].split(".")[2]: r["status"] for r in results
           if r["status"] not in ("success", "pass")}
    assert (run.returncode == 0) == (not {*bad.values()} - {"warn"}), run.stdout
    return bad


def test_models_depend_on_the_postgres_load():
    graph = defs.resolve_job_def("dbt_job").asset_layer.asset_graph
    for model in dbt.FORM_D_MODELS:
        asset = graph.get(dg.AssetKey(model))
        assert asset.parent_keys == {dg.AssetKey("pg_bronze_form_d")}
    offering = graph.get(dg.AssetKey(["marts", "fct_filing"]))
    assert offering.parent_keys == set(map(dg.AssetKey, dbt.FORM_D_MODELS))
    # Form D must build in a warehouse that never loaded Form ADV.
    selected = {key.path[-1] for key in graph.materializable_asset_keys}
    assert not selected & {*FORM_ADV_MODELS, *FORM_ADV_MARTS}
    graph = defs.resolve_job_def("dbt_form_adv_job").asset_layer.asset_graph
    assert {key.path[-1] for key in graph.materializable_asset_keys} == {
        *FORM_ADV_MODELS, *FORM_ADV_MARTS}
    for model in FORM_ADV_MODELS:
        assert graph.get(dg.AssetKey(model)).parent_keys == {dg.AssetKey("pg_bronze_form_adv")}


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


def test_form_adv_compares_with_the_same_month_of_the_year_before(connect, monkeypatch):
    profile = [{"period": period, "rows": rows, "null_percent": {"state": 0}}
               for period, rows in (("2025-02", 20), ("2025-03", 100), ("2026-02", 20), ("2026-03", 119))]
    monkeypatch.setattr(dbt, "period_profile", lambda conn, model: profile)
    # March always has far more filings than February, so only the late months are unusual.
    late, = dbt_form_adv.form_adv_source_periods().metadata["unusual"].value
    assert late.endswith("is late, the newest period is 2026-03")
    profile[-1]["rows"] = 130
    found = dbt_form_adv.form_adv_source_periods().metadata["unusual"].value
    assert found == [late, "2026-03: rows changed by +30%"]


def test_build_passes_then_names_the_broken_rule(warehouse, tmp_path):
    assert build(tmp_path) == {}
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
            SELECT submission_type, is_amendment, total_amount_sold, cik, issuer_count, file_number
            FROM marts.fct_filing ORDER BY accession_number""").fetchall()
        assert [tuple(f.values()) for f in filings] == [
            ("D", False, 100, "0001234567", 2, "021-000001"),
            ("D/A", True, 150, "0001234567", 1, "021-000001"),
        ]
        issuers = conn.execute(
            "SELECT cik, entity_name FROM marts.dim_issuer ORDER BY cik").fetchall()
        assert [tuple(i.values()) for i in issuers] == [
            ("0001234567", "Fund II"), ("0007654321", "Second"),
        ]
        funds = conn.execute("""
            SELECT adviser_type, is_current, gross_asset_value
            FROM marts.fct_fund_snapshot JOIN marts.dim_adviser USING (crd_number)""").fetchall()
        assert [tuple(f.values()) for f in funds] == [("Registered", True, 100)]
        links = conn.execute("SELECT fund_id, file_number FROM marts.bridge_fund_offering").fetchall()
        assert [tuple(link.values()) for link in links] == [("805-0000000001", "021-000001")]
        # The two adviser lists now disagree about the fund they share.
        conn.execute("""UPDATE bronze.form_adv__era_schedule_d_7b1 SET "Gross Asset Value" = '7'""")
        conn.execute("""UPDATE bronze.form_d__issuers SET "ISSUER_SEQ_KEY" = '101',
                        "IS_PRIMARYISSUER_FLAG" = 'YES'""")
        conn.execute("""UPDATE bronze.form_d__offering SET "TOTALAMOUNTSOLD" = 'unknown'""")
    bad = build(tmp_path)
    assert bad["form_d_issuer_key_is_unique"] == "fail"
    assert bad["form_d_one_primary_issuer_per_filing"] == "fail"
    # A failed test stops the tables behind it.
    assert bad["dim_issuer"] == bad["fct_filing"] == bad["fct_offering"] == "skipped"
    # Text that is not a number stops the model. The previous table stays.
    assert bad["stg_form_d__offerings"] == "error"
    assert bad["form_d_rows_match_bronze"] == "skipped"
    assert bad["form_adv_fund_key_is_unique"] == "fail"
    assert bad["dim_private_fund"] == bad["fct_fund_snapshot"] == "skipped"
    assert bad["bridge_fund_offering"] == "skipped"
    with warehouse() as conn:
        sold = conn.execute("SELECT sum(total_amount_sold) s FROM staging.stg_form_d__offerings")
        assert sold.fetchone()["s"] == 250
        conn.execute("""UPDATE bronze.form_d__issuers SET "ISSUER_SEQ_KEY" = '102',
                        "IS_PRIMARYISSUER_FLAG" = 'NO' WHERE ctid = (
                            SELECT min(ctid) FROM bronze.form_d__issuers
                            WHERE "ACCESSIONNUMBER" = %s)""", (NOTICE,))
        conn.execute("""UPDATE bronze.form_d__offering SET "TOTALAMOUNTSOLD" = '100'""")
        conn.execute("""UPDATE bronze.form_adv__era_schedule_d_7b1 SET "Gross Asset Value" = '100'""")
    assert build(tmp_path) == {}
    # One adviser row was set aside. Its fund warns and stays out, the other funds are built.
    with warehouse() as conn:
        conn.execute("""INSERT INTO bronze.form_adv__era_schedule_d_7b1
                        SELECT (jsonb_populate_record(t, '{"FilingID": "2", "Fund ID": "805-2"}')).*
                        FROM bronze.form_adv__era_schedule_d_7b1 t""")
    assert build(tmp_path) == {"form_adv_funds_have_a_filing": "warn"}
    with warehouse() as conn:
        funds = conn.execute("SELECT fund_id FROM marts.fct_fund_snapshot").fetchall()
        assert [f["fund_id"] for f in funds] == ["805-0000000001"]
