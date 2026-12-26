"""Connections to the lake (S3 API) and the ingestion state table."""
import os

import boto3
import psycopg
from botocore.exceptions import ClientError
from psycopg.rows import dict_row


def bucket() -> str:
    return os.environ["S3_BUCKET"]


def s3_client():
    """Connect without probing or creating the bucket."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )


def s3():
    client = s3_client()
    try:
        client.head_bucket(Bucket=bucket())
    except ClientError as err:
        if err.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        client.create_bucket(Bucket=bucket())
    return client


def warehouse(*, connect_timeout: int | None = None):
    return psycopg.connect(
        host=os.environ.get("WAREHOUSE_HOST", "postgres"),
        dbname="warehouse",
        connect_timeout=connect_timeout,
        user="warehouse",
        password=os.environ["WAREHOUSE_PASSWORD"],
        row_factory=dict_row,
    )


def known_versions(source: str) -> dict[tuple[str, str], tuple[str | None, str | None]]:
    with warehouse() as conn:
        rows = conn.execute(
            """SELECT file_name, version, source_marker_type, source_marker
               FROM ops.ingestion_file WHERE source = %s""", (source,)
        ).fetchall()
    return {
        (r["file_name"], r["version"]): (r["source_marker_type"], r["source_marker"])
        for r in rows
    }


def pending_bronze(source: str, *, backfill=False, period=None) -> list[dict]:
    """Validate the selected inventory before returning live or legacy candidates."""
    with warehouse() as conn:
        inconsistent = conn.execute(
            """SELECT f.file_name, f.version FROM ops.ingestion_file f
               LEFT JOIN ops.bronze_table t USING (source, file_name, version)
               WHERE f.source = %s AND (%s::text IS NULL OR f.period = %s)
               GROUP BY f.source, f.file_name, f.version
               HAVING count(t.table_name) <> coalesce(f.bronze_table_count, 0)
                 OR sum(t.row_count) <> f.bronze_rows
                 OR sum(t.rejected_rows) <> f.rejected_rows LIMIT 1""",
            (source, period, period),
        ).fetchone()
        if inconsistent:
            raise ValueError(f"Inconsistent bronze inventory for {source}: {inconsistent}")
        if backfill:
            # Match current_bronze_revision so an older revision never appears first.
            return conn.execute(
                """SELECT * FROM ops.ingestion_file
                   WHERE source = %s AND (%s::text IS NULL OR period = %s)
                     AND bronze_at IS NOT NULL AND bronze_table_count IS NULL
                   ORDER BY period, downloaded_at DESC, file_name, version""",
                (source, period, period),
            ).fetchall()
        return conn.execute(
            """SELECT * FROM ops.ingestion_file WHERE source = %s AND bronze_at IS NULL
               ORDER BY period, downloaded_at, file_name, version""",
            (source,),
        ).fetchall()


def superseded(record: dict) -> bool:
    """Whether a newer download of the same period is already published."""
    with warehouse() as conn:
        return conn.execute(
            """SELECT EXISTS (SELECT FROM ops.current_bronze_revision
                              WHERE source = %s AND period = %s AND downloaded_at > %s) AS newer""",
            (record["source"], record["period"], record["downloaded_at"]),
        ).fetchone()["newer"]


def pending_warehouse(source: str) -> list[str]:
    """Periods whose newest publication was never loaded. A deliberate replay is not pending."""
    with warehouse() as conn:
        rows = conn.execute(
            """SELECT period FROM ops.current_bronze_revision b
               WHERE source = %s AND NOT EXISTS (
                   SELECT FROM ops.warehouse_load l
                   WHERE (l.source, l.file_name, l.version) = (b.source, b.file_name, b.version))
               ORDER BY period""", (source,)
        ).fetchall()
    return [r["period"] for r in rows]


def publish_bronze(conn, record, entries, run_id):
    """The caller holds the period lock. Commit all entries and completion together."""
    rows = sum(e["row_count"] for e in entries)
    rejected = sum(e["rejected_rows"] for e in entries)
    identity = record["source"], record["file_name"], record["version"]
    backfill = record["bronze_at"] is not None
    if backfill and (rows, rejected) != (record["bronze_rows"], record["rejected_rows"]):
        raise ValueError(
            f"Historical counts differ for {identity}: expected "
            f"{record['bronze_rows']} accepted, {record['rejected_rows']} rejected, "
            f"got {rows} accepted, {rejected} rejected"
        )
    with conn.transaction():
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO ops.bronze_table
                   (source, file_name, version, table_name, member_name, parquet_key, rejects_key,
                    row_count, rejected_rows, column_names, content_sha256, rejects_sha256,
                    checksum_version, manifest_origin, run_id)
                   VALUES (%(source)s, %(file_name)s, %(version)s, %(table_name)s, %(member_name)s,
                           %(parquet_key)s, %(rejects_key)s, %(row_count)s, %(rejected_rows)s,
                           %(column_names)s, %(content_sha256)s, %(rejects_sha256)s,
                           %(checksum_version)s, %(manifest_origin)s, %(run_id)s)""",
                entries,
            )
        if backfill:
            result = conn.execute(
                """UPDATE ops.ingestion_file SET bronze_table_count = %s
                   WHERE source = %s AND file_name = %s AND version = %s
                     AND bronze_at IS NOT NULL AND bronze_table_count IS NULL
                     AND bronze_rows = %s AND rejected_rows = %s""",
                (len(entries), *identity, rows, rejected),
            )
        else:
            result = conn.execute(
                """UPDATE ops.ingestion_file
                   SET bronze_at = clock_timestamp(), bronze_run_id = %s, bronze_table_count = %s,
                       bronze_rows = %s, rejected_rows = %s
                   WHERE source = %s AND file_name = %s AND version = %s AND bronze_at IS NULL""",
                (run_id, len(entries), rows, rejected, *identity),
            )
        if result.rowcount != 1:
            raise RuntimeError("Archive state changed during bronze publication")
