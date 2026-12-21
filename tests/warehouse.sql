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
       OR has_schema_privilege('bi_reader', 'ops', 'USAGE')
       OR has_schema_privilege('bi_reader', 'bronze', 'USAGE')
       OR has_schema_privilege('bi_reader', 'staging', 'USAGE')
       OR NOT has_schema_privilege('warehouse', 'bronze', 'CREATE')
       OR NOT has_schema_privilege('warehouse', 'staging', 'CREATE')
       OR has_table_privilege('warehouse', 'ops.bronze_table', 'UPDATE,DELETE,TRUNCATE')
       OR has_table_privilege('warehouse', 'ops.warehouse_load', 'UPDATE,DELETE,TRUNCATE') THEN
        RAISE EXCEPTION 'Unexpected warehouse or BI permissions';
    END IF;
END $$;

-- Two revisions, a pending correction, and another period with no successful load.
INSERT INTO ops.ingestion_file (source, file_name, version, period, raw_key, sha256, size_bytes)
VALUES ('fixture', 'jan', 'A', '01', 'a', 'a', 1),
       ('fixture', 'jan', 'B', '01', 'b', 'b', 2),
       ('fixture', 'jan', 'C', '01', 'c', 'c', 3),
       ('fixture', 'feb', 'A', '02', 'd', 'd', 4),
       ('fixture', 'mar', 'A', '03', 'e', 'e', 5);

INSERT INTO ops.warehouse_load
    (source, file_name, version, dagster_run_id, started_at, completed_at,
     rows_loaded, tables_loaded, load_reason)
VALUES ('fixture', 'jan', 'A', 'run1', now(), now(), 1, 1, 'initial'),
       ('fixture', 'jan', 'B', 'run2', now(), now(), 2, 1, 'revision'),
       ('fixture', 'jan', 'B', 'run3', now(), now(), 2, 1, 'replay'),
       ('fixture', 'mar', 'A', 'run3', now(), now(), 5, 1, 'initial');

SAVEPOINT replacement;
INSERT INTO ops.warehouse_load
    (source, file_name, version, dagster_run_id, started_at, rows_loaded, tables_loaded, load_reason)
VALUES ('fixture', 'jan', 'C', 'run4', now(), 3, 1, 'revision');
ROLLBACK TO replacement;

DO $$
BEGIN
    IF (SELECT count(*) FROM ops.warehouse_load WHERE source = 'fixture') <> 4
       OR (SELECT count(*) FROM ops.current_warehouse_revision WHERE source = 'fixture') <> 2
       OR NOT EXISTS (SELECT FROM ops.current_warehouse_revision WHERE source = 'fixture'
                      AND period = '01' AND version = 'B' AND dagster_run_id = 'run3') THEN
        RAISE EXCEPTION 'Replay or failed replacement changed load history';
    END IF;
    BEGIN
        INSERT INTO ops.warehouse_load
            (source, file_name, version, dagster_run_id, started_at,
             rows_loaded, tables_loaded, load_reason)
        VALUES ('fixture', 'jan', 'missing', 'run5', now(), 1, 1, 'initial');
        RAISE EXCEPTION 'Orphaned load accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE ops.ingestion_file SET source_marker_type = 'etag' WHERE source = 'fixture';
        RAISE EXCEPTION 'Marker type without a marker accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE ops.ingestion_file SET bronze_at = now() WHERE source = 'fixture';
        RAISE EXCEPTION 'Parquet completion without row counts accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;

DO $$
DECLARE
    bad record;
BEGIN
    FOR bad IN SELECT * FROM (VALUES
        (-1, 1, 'initial', now()), (1, 0, 'revision', now()),
        (1, 1, 'unknown', now()), (1, 1, 'replay', now() - interval '1 second')
    ) AS cases(n, tables, reason, finished)
    LOOP
        BEGIN
            INSERT INTO ops.warehouse_load
                (source, file_name, version, dagster_run_id, started_at, completed_at,
                 rows_loaded, tables_loaded, load_reason)
            VALUES ('fixture', 'jan', 'B', 'bad', now(), bad.finished, bad.n, bad.tables, bad.reason);
            RAISE EXCEPTION 'Invalid load accepted: %', bad;
        EXCEPTION WHEN check_violation THEN NULL;
        END;
    END LOOP;
END $$;

-- A table may recur across revisions, with separate objects and reject histories.
INSERT INTO ops.bronze_table (
    source, file_name, version, table_name, member_name, parquet_key, rejects_key,
    row_count, rejected_rows, column_names, content_sha256, rejects_sha256,
    checksum_version, manifest_origin, run_id
) VALUES
    ('fixture','jan','A','fund','fund.csv','bronze/a/data.parquet',NULL,
     0,0,ARRAY['id'],repeat('a',64),NULL,1,'reconstructed','backfill'),
    ('fixture','jan','B','fund','fund.csv','bronze/b/data.parquet','rejects/b/rejects.json',
     9,1,ARRAY['id','name'],repeat('b',64),repeat('c',64),1,'live','run2');

DO $$
DECLARE
    entry ops.bronze_table;
    bad jsonb;
BEGIN
    SELECT * INTO STRICT entry FROM ops.bronze_table
        WHERE source = 'fixture' AND version = 'A';
    FOR bad IN SELECT value FROM jsonb_array_elements('[
        {"row_count": -1}, {"rejected_rows": 1}, {"rejects_key": "rejects/c/rejects.json"},
        {"content_sha256": "invalid"}, {"checksum_version": 0}, {"column_names": []},
        {"manifest_origin": "unknown"}, {"run_id": ""}
    ]')
    LOOP
        BEGIN
            INSERT INTO ops.bronze_table SELECT * FROM jsonb_populate_record(
                entry, bad || '{"version":"C","parquet_key":"bronze/c/data.parquet"}'::jsonb);
            RAISE EXCEPTION 'Invalid manifest accepted: %', bad;
        EXCEPTION WHEN check_violation THEN NULL;
        END;
    END LOOP;
    BEGIN
        INSERT INTO ops.bronze_table SELECT * FROM jsonb_populate_record(
            entry, '{"version":"missing","parquet_key":"bronze/d/data.parquet"}');
        RAISE EXCEPTION 'Orphaned manifest accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO ops.bronze_table SELECT * FROM jsonb_populate_record(
            entry, '{"version":"C"}');
        RAISE EXCEPTION 'Shared object key accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
END $$;
ROLLBACK;
