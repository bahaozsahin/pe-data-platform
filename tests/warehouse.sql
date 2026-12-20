-- Exercise permissions on a new mart as the same role that builds the warehouse.
BEGIN;
CREATE TABLE marts.read_access_probe (id int);
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM ops.schema_migrations
        WHERE version = '20261220000100' AND applied_at IS NOT NULL AND applied_by = 'warehouse'
    ) THEN
        RAISE EXCEPTION 'Missing warehouse baseline audit record';
    END IF;

    IF NOT has_table_privilege('warehouse', 'ops.ingestion_file', 'INSERT')
       OR NOT has_table_privilege('warehouse', 'ops.ingestion_file', 'UPDATE')
       OR NOT has_schema_privilege('bi_reader', 'marts', 'USAGE')
       OR NOT has_table_privilege('bi_reader', 'marts.read_access_probe', 'SELECT')
       OR has_table_privilege('bi_reader', 'marts.read_access_probe', 'INSERT,UPDATE,DELETE')
       OR has_schema_privilege('bi_reader', 'ops', 'USAGE') THEN
        RAISE EXCEPTION 'Unexpected warehouse or BI permissions';
    END IF;
END $$;
ROLLBACK;
