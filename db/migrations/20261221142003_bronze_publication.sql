-- migrate:up
-- Fail fast behind a busy reader. Existing conversions keep NULL until verified backfill.
SET LOCAL lock_timeout = '2s';
ALTER TABLE ops.ingestion_file ADD COLUMN bronze_table_count integer
    CHECK (bronze_table_count IS NULL OR (bronze_table_count > 0 AND bronze_at IS NOT NULL));

-- A later backfill must never make an older download current.
CREATE VIEW ops.current_bronze_revision AS
SELECT DISTINCT ON (source, period)
    source, period, file_name, version, downloaded_at, bronze_at,
    bronze_table_count, bronze_rows, rejected_rows
FROM ops.ingestion_file
WHERE bronze_table_count IS NOT NULL
ORDER BY source, period, downloaded_at DESC, file_name, version;

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'Removing the publication marker would hide live revisions.';
END $$;
