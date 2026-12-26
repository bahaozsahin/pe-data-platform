"""Dagster entry point. It only collects; each source or layer defines its own assets, job and schedule.

Add a source or layer as a module in `pe_platform.assets` exposing `assets`, `checks`, `job` and
`schedule` (all but `assets` optional), then add it to MODULES.
"""
import dagster as dg

from pe_platform.assets import dbt, form_adv, form_d, maintenance, schema_prepare, warehouse_load

MODULES = [form_adv, form_d, dbt, maintenance, schema_prepare, warehouse_load]

defs = dg.Definitions(
    assets=[a for m in MODULES for a in m.assets],
    asset_checks=[c for m in MODULES for c in getattr(m, "checks", [])],
    jobs=[m.job for m in MODULES if hasattr(m, "job")],
    schedules=[m.schedule for m in MODULES if hasattr(m, "schedule")],
)
