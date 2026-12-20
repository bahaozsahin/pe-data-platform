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
    """Newest downloaded revision per file, when it is not in bronze yet."""
    with warehouse() as conn:
        return conn.execute(
            """SELECT * FROM (
                 SELECT DISTINCT ON (file_name) * FROM ops.ingestion_file
                 WHERE source = %s ORDER BY file_name, downloaded_at DESC
               ) latest WHERE bronze_at IS NULL ORDER BY period""",
            (source,),
        ).fetchall()
