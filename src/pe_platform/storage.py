"""Connections to the lake (S3 API) and the ingestion state table."""
import os

import boto3
import psycopg
from botocore.exceptions import ClientError
from psycopg.rows import dict_row


def bucket() -> str:
    return os.environ["S3_BUCKET"]


def s3():
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    try:
        client.head_bucket(Bucket=bucket())
    except ClientError as err:
        if err.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        client.create_bucket(Bucket=bucket())
    return client


def warehouse():
    return psycopg.connect(
        host=os.environ.get("WAREHOUSE_HOST", "postgres"),
        dbname="warehouse",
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


def pending_bronze(source: str) -> list[dict]:
    """Process every unconverted archive. Leave legacy conversions for backfill."""
    with warehouse() as conn:
        inconsistent = conn.execute(
            """SELECT f.file_name, f.version FROM ops.ingestion_file f
               LEFT JOIN ops.bronze_table t USING (source, file_name, version)
               WHERE f.source = %s GROUP BY f.source, f.file_name, f.version
               HAVING count(t.table_name) <> coalesce(f.bronze_table_count, 0)
                 OR sum(t.row_count) <> f.bronze_rows
                 OR sum(t.rejected_rows) <> f.rejected_rows LIMIT 1""",
            (source,),
        ).fetchone()
        if inconsistent:
            raise ValueError(f"Inconsistent bronze inventory for {source}: {inconsistent}")
        return conn.execute(
            """SELECT * FROM ops.ingestion_file WHERE source = %s AND bronze_at IS NULL
               ORDER BY period, downloaded_at, file_name, version""",
            (source,),
        ).fetchall()


def publish_bronze(conn, record, entries, run_id):
    """The caller holds the period lock. Commit all entries and completion together."""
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
        result = conn.execute(
            """UPDATE ops.ingestion_file
               SET bronze_at = clock_timestamp(), bronze_run_id = %s, bronze_table_count = %s,
                   bronze_rows = %s, rejected_rows = %s
               WHERE source = %s AND file_name = %s AND version = %s AND bronze_at IS NULL""",
            (run_id, len(entries), sum(e["row_count"] for e in entries),
             sum(e["rejected_rows"] for e in entries), record["source"], record["file_name"],
             record["version"]),
        )
        if result.rowcount != 1:
            raise RuntimeError("Archive state changed during bronze publication")
