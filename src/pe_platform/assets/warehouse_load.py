"""Manual single-period warehouse loads. Preview unless explicitly applied."""
import json
import re
from collections import Counter
from dataclasses import asdict

import dagster as dg

from pe_platform.assets.common import LOAD_ERRORS, load_error
from pe_platform.warehouse.load_manager import ManagedLoadResult, manage_load
from pe_platform.warehouse.planner import LoadAction, Revision, dry_run
from pe_platform.warehouse.recovery import UnresolvedLoadCommit

assets = []
PERIODS = {"form_adv": r"[0-9]{4}-(0[1-9]|1[0-2])", "form_d": r"[0-9]{4}-Q[1-4]"}


def _execution(result: ManagedLoadResult) -> dict:
    # Keep individual table actions and their nested plans out of Dagster logs.
    metrics = (
        "outcome", "load_id", "current_load_id", "tables_verified", "tables_reused",
        "tables_replaced", "verified_rows", "rows_deleted", "rows_copied", "attempts",
        "retries", "lock_conflicts", "replans", "retry_delay_ms", "recovery_probes",
        "recovered_commit", "superseded", "recovery_ms", "files_downloaded", "parquet_bytes",
        "preview_ms", "locked_plan_ms", "download_ms", "validation_ms", "preparation_ms",
        "writer_ms", "audit_ms", "transaction_ms", "elapsed_ms",
    )
    return {**asdict(result.revision), **{key: getattr(result, key) for key in metrics}}


class LoadConfig(dg.Config):
    source: str
    period: str
    dry_run: bool = True
    file_name: str | None = None
    version: str | None = None
    repair: bool = False

    def target(self) -> Revision | None:
        if self.source not in PERIODS:
            raise dg.Failure(f"Unknown source: {self.source}")
        if not re.fullmatch(PERIODS[self.source], self.period):
            raise dg.Failure(f"Invalid period for {self.source}: {self.period}")
        if self.file_name is None and self.version is None:
            return None
        if not (self.file_name and self.file_name.strip() and self.version and self.version.strip()):
            raise dg.Failure("Supply both file_name and version for a replay")
        return Revision(self.file_name, self.version)


@dg.op
def load_bronze_period(context: dg.OpExecutionContext, config: LoadConfig):
    replay = config.target()
    source, period, run_id = config.source, config.period, context.run.run_id
    summary = {
        "source": source, "period": period, "run_id": run_id,
        "mode": "preview" if config.dry_run else "apply",
        "selection": "loaded" if config.repair else "explicit" if replay else "latest",
    }
    failure = None
    try:
        if config.dry_run:
            plan = dry_run(source, period, replay=replay, repair=config.repair)
            counts = Counter(a.action for a in plan.actions)
            summary.update(
                **asdict(plan.incoming_revision), outcome=plan.outcome,
                current_load_id=plan.warehouse_load_id, schema_status=plan.schema.status,
                tables_inspected=plan.schema.tables_inspected,
                schema_changes=dict(Counter(a.change_type for a in plan.schema.actions)),
                action_counts={a.value: counts[a] for a in LoadAction},
                rows_to_verify=sum(a.expected_rows for a in plan.actions),
                estimated_deletes=plan.estimated_deletes, estimated_copies=plan.estimated_copies,
            )
            if plan.schema.issues:
                raise dg.Failure(
                    f"Blocked schema for {source}/{period}: {plan.schema.issues[0].code}",
                    metadata=summary, allow_retries=False,
                )
        else:
            summary.update(_execution(
                manage_load(source, period, run_id, replay=replay, repair=config.repair)
            ))
    except LOAD_ERRORS as exc:
        if isinstance(exc, UnresolvedLoadCommit):
            summary["candidate_load_id"] = exc.load_id
        failure = dg.Failure(
            f"{load_error(exc)} for {source}/{period}, run {run_id}. Inspect warehouse history.",
            metadata=summary, allow_retries=False,
        )
    if failure:
        raise failure

    context.log.info("Warehouse load: %s", json.dumps(summary))
    return dg.Output(summary, metadata=summary)


@dg.job(name="warehouse_bronze_load_job")
def job():
    load_bronze_period()
