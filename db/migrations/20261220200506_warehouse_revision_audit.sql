-- migrate:up
CREATE SCHEMA bronze AUTHORIZATION warehouse;
CREATE SCHEMA staging AUTHORIZATION warehouse;

-- Older archives retain their original identity and unknown provenance stays NULL.
ALTER TABLE ops.ingestion_file
    ADD COLUMN source_url text,
    ADD COLUMN source_marker_type text CHECK (source_marker_type IN
        ('uploaded_on', 'etag', 'last_modified')),
    ADD COLUMN source_marker text CHECK (btrim(source_marker) <> ''),
    ADD COLUMN source_modified_at timestamptz,
    ADD COLUMN download_run_id text,
    ADD COLUMN bronze_run_id text,
    ADD CONSTRAINT marker_pair CHECK ((source_marker IS NULL) = (source_marker_type IS NULL)),
    ADD CONSTRAINT ingestion_counts CHECK (
        size_bytes >= 0 AND bronze_rows >= 0 AND rejected_rows >= 0
    ),
    ADD CONSTRAINT bronze_completion CHECK (
        (bronze_at IS NULL AND bronze_rows IS NULL AND rejected_rows IS NULL AND bronze_run_id IS NULL)
        OR (bronze_at IS NOT NULL AND bronze_rows IS NOT NULL AND rejected_rows IS NOT NULL)
    );

-- The loader appends a success in the same transaction as the period replacement.
CREATE TABLE ops.warehouse_load (
    load_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source text NOT NULL,
    file_name text NOT NULL,
    version text NOT NULL,
    dagster_run_id text NOT NULL CHECK (btrim(dagster_run_id) <> ''),
    started_at timestamptz NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    rows_loaded bigint NOT NULL CHECK (rows_loaded >= 0),
    tables_loaded integer NOT NULL CHECK (tables_loaded > 0),
    load_reason text NOT NULL CHECK (load_reason IN ('initial', 'revision', 'replay')),
    CHECK (completed_at >= started_at),
    FOREIGN KEY (source, file_name, version)
        REFERENCES ops.ingestion_file (source, file_name, version)
);
CREATE INDEX warehouse_load_file_idx ON ops.warehouse_load (source, file_name, version);
REVOKE UPDATE, DELETE, TRUNCATE ON ops.warehouse_load FROM warehouse;

CREATE VIEW ops.current_warehouse_revision AS
SELECT DISTINCT ON (f.source, f.period)
    f.source, f.period, f.file_name, f.version, l.load_id, l.dagster_run_id,
    l.completed_at, l.rows_loaded, l.tables_loaded, l.load_reason
FROM ops.warehouse_load AS l
JOIN ops.ingestion_file AS f USING (source, file_name, version)
ORDER BY f.source, f.period, l.completed_at DESC, l.load_id DESC;

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'Dropping revision history would lose audit data. Apply a forward migration.';
END $$;
