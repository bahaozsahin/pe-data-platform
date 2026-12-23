"""Manual, single-period bronze schema preparation. No data loading or schedule."""
import re
from collections import Counter
from dataclasses import asdict

import dagster as dg

from pe_platform.assets.common import BRONZE_FORMATS
from pe_platform.warehouse.manager import SchemaBusy, UnresolvedCommit, manage_schema
from pe_platform.warehouse.planner import PlanningError, Revision, dry_run

assets = []
_PERIODS = {"form_adv": r"[0-9]{4}-(0[1-9]|1[0-2])", "form_d": r"[0-9]{4}-Q[1-4]"}


class SchemaConfig(dg.Config):
    source: str
    period: str
    dry_run: bool = True
    file_name: str | None = None
    version: str | None = None

    def target(self) -> Revision | None:
        if self.source not in BRONZE_FORMATS or self.source not in _PERIODS:
            raise dg.Failure(f"Unknown source: {self.source}")
        if not re.fullmatch(_PERIODS[self.source], self.period):
            raise dg.Failure(f"Invalid period for {self.source}: {self.period}")
        if self.file_name is None and self.version is None:
            return None
        if not (self.file_name and self.file_name.strip() and self.version and self.version.strip()):
            raise dg.Failure("Supply both file_name and version for a replay")
        return Revision(self.file_name, self.version)


@dg.op
def prepare_bronze_schema(context: dg.OpExecutionContext, config: SchemaConfig):
    replay = config.target()
    source, period, run_id = config.source, config.period, context.run.run_id
    summary = {
        "source": source, "period": period, "run_id": run_id,
        "mode": "preview" if config.dry_run else "apply",
        "selection": "explicit" if replay else "latest",
    }
    try:
        if config.dry_run:
            plan = dry_run(source, period, replay=replay)
            schema = plan.schema
            counts = Counter(a.change_type for a in schema.actions)
            summary.update(
                **asdict(plan.incoming_revision), status=schema.status,
                tables_inspected=schema.tables_inspected, planned_tables=counts["create_table"],
                planned_columns=counts["add_column"], planned_indexes=counts["create_index"],
                retained_columns=len(schema.retained_columns),
            )
            if schema.issues:
                raise dg.Failure(
                    f"Blocked schema preview for {source}/{period}: {schema.issues[0].code}",
                    metadata={**summary, "issues": [asdict(i) for i in schema.issues]},
                )
        else:
            result = manage_schema(source, period, run_id, replay=replay)
            summary.update(
                **asdict(result.revision), status=result.status, tables_inspected=result.tables_inspected,
                tables_created=result.tables_created, columns_added=result.columns_added,
                indexes_created=result.indexes_created, audit_events_written=len(result.event_ids),
                attempts=result.attempts, retries=result.retries, lock_conflicts=result.lock_conflicts,
                retry_delay_ms=result.retry_delay_ms, reconciled_commits=result.reconciled_commits,
                ddl_ms=result.ddl_ms, elapsed_ms=result.elapsed_ms, final_schema_status="ready",
            )
    except (PlanningError, SchemaBusy, UnresolvedCommit) as exc:
        raise dg.Failure(
            f"{type(exc).__name__} for {source}/{period}: {exc}. "
            f"Check ops.warehouse_schema_change for dagster_run_id={run_id} before rerunning.",
            metadata=summary, allow_retries=False,
        ) from exc

    context.log.info("Bronze schema: %s", summary)
    if not config.dry_run:
        summary["event_ids"] = list(result.event_ids)
    return dg.Output(summary, metadata=summary)


@dg.job(name="warehouse_schema_prepare_job")
def job():
    prepare_bronze_schema()
