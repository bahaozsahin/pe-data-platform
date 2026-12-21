-- migrate:up
CREATE TABLE ops.bronze_table (
    source text NOT NULL,
    file_name text NOT NULL,
    version text NOT NULL,
    table_name text NOT NULL CHECK (btrim(table_name) <> ''),
    member_name text NOT NULL CHECK (btrim(member_name) <> ''),
    parquet_key text NOT NULL UNIQUE CHECK (parquet_key LIKE 'bronze/%/data.parquet'),
    rejects_key text UNIQUE CHECK (rejects_key LIKE 'rejects/%/rejects.json'),
    row_count bigint NOT NULL CHECK (row_count >= 0),
    rejected_rows bigint NOT NULL CHECK (rejected_rows >= 0),
    column_names text[] NOT NULL CHECK (
        cardinality(column_names) > 0 AND array_ndims(column_names) = 1
        AND array_position(column_names, NULL) IS NULL
    ),
    content_sha256 text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    rejects_sha256 text CHECK (rejects_sha256 ~ '^[0-9a-f]{64}$'),
    checksum_version smallint NOT NULL CHECK (checksum_version > 0),
    manifest_origin text NOT NULL CHECK (manifest_origin IN ('live', 'reconstructed')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    run_id text NOT NULL CHECK (btrim(run_id) <> ''),
    PRIMARY KEY (source, file_name, version, table_name),
    FOREIGN KEY (source, file_name, version)
        REFERENCES ops.ingestion_file (source, file_name, version),
    CHECK ((rejected_rows > 0) = (rejects_key IS NOT NULL)),
    CHECK ((rejected_rows > 0) = (rejects_sha256 IS NOT NULL))
);

REVOKE UPDATE, DELETE, TRUNCATE ON ops.bronze_table FROM warehouse;

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'Dropping manifests would lose revision history. Apply a forward migration.';
END $$;
