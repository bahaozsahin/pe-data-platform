-- migrate:up
-- dbmate creates ops and the ledger before running this migration. Existing
-- volumes already have ops.ingestion_file and marts from the original init.sh.
ALTER TABLE ops.schema_migrations
    ADD COLUMN applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN applied_by text NOT NULL DEFAULT current_user;

CREATE SCHEMA IF NOT EXISTS marts AUTHORIZATION warehouse;
GRANT USAGE ON SCHEMA marts TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE warehouse IN SCHEMA marts
    GRANT SELECT ON TABLES TO bi_reader;

CREATE TABLE IF NOT EXISTS ops.ingestion_file (
    source text NOT NULL,
    file_name text NOT NULL,
    version text NOT NULL,
    period text NOT NULL,
    raw_key text NOT NULL,
    sha256 text NOT NULL,
    size_bytes bigint NOT NULL,
    downloaded_at timestamptz NOT NULL DEFAULT now(),
    bronze_at timestamptz,
    bronze_rows bigint,
    rejected_rows bigint,
    PRIMARY KEY (source, file_name, version)
);

-- Require the legacy ingestion columns and conflict key before adopting a volume.
EXPLAIN INSERT INTO ops.ingestion_file
    (source, file_name, version, period, raw_key, sha256, size_bytes,
     downloaded_at, bronze_at, bronze_rows, rejected_rows)
VALUES ('', '', '', '', '', '', 0, now(), NULL, NULL, NULL)
ON CONFLICT (source, file_name, version) DO NOTHING;

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'The warehouse baseline owns ingestion history. Apply a forward migration.';
END $$;
