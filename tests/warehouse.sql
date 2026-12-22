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

-- The hashes below represent parsed values. B changes values at equal counts,
-- C changes only rejects, D reorders columns, E reissues D and F adds a column.
CREATE TEMP TABLE samples AS
SELECT * FROM (VALUES
    ('A','fund',5,'a',0,'id,name',1), ('A','extra',2,'e',0,'id',1),
    ('B','fund',5,'b',0,'id,name',1),
    ('C','fund',5,'b',1,'id,name',1), ('C','extra',2,'e',0,'id',1),
    ('D','fund',5,'b',1,'name,id',1),
    ('E','fund',5,'b',1,'name,id',1),
    ('F','fund',5,'c',0,'name,id,date',1),
    ('G','fund',6,'d',0,'name,id,date',2),
    ('I','fund',6,'d',0,'name,id,date',2),
    ('J','fund',6,'d',0,'name,id,date',2)
) AS v(version, name, accepted, digest, rejected, headers, format);

INSERT INTO ops.ingestion_file (source, file_name, version, period, raw_key, sha256, size_bytes,
                                downloaded_at, bronze_at, bronze_rows, rejected_rows, bronze_table_count)
SELECT 'audit', 'jan', version, '01', 'raw/' || version, version, 100,
       now() + ascii(version) * interval '1 minute', now() + interval '1 day',
       sum(accepted), sum(rejected), count(*) + (version = 'J')::int
FROM samples GROUP BY version;

-- H is a pending download. J has a partial inventory. K is a newer pending download.
INSERT INTO ops.ingestion_file (source,file_name,version,period,raw_key,sha256,size_bytes,downloaded_at)
SELECT 'audit','jan',v,'01','raw/' || v,v,100,now() + ascii(v) * interval '1 minute'
FROM (VALUES ('H'), ('K')) versions(v);

INSERT INTO ops.bronze_table (source,file_name,version,table_name,member_name,parquet_key,
    rejects_key,row_count,rejected_rows,column_names,content_sha256,rejects_sha256,
    checksum_version,manifest_origin,run_id,recorded_at)
SELECT 'audit','jan',version,name,name,'bronze/' || version || '/' || name || '/data.parquet',
       CASE WHEN rejected > 0 THEN 'rejects/' || version || '/rejects.json' END,
       accepted,rejected,string_to_array(headers,','),repeat(digest,64),
       CASE WHEN rejected > 0 THEN repeat('f',64) END,format,
       CASE WHEN version='A' THEN 'reconstructed' ELSE 'live' END, 'run-' || version,
       now() + CASE WHEN version='A' THEN interval '3 days' ELSE interval '1 day' END
FROM samples;

DO $$
BEGIN
    IF (SELECT array_agg(change_type ORDER BY revision_number)
        FROM ops.revision_table_changes WHERE source='audit' AND table_name='fund')
        IS DISTINCT FROM ARRAY['initial','changed','changed','changed','unchanged','changed','incomparable']
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='B'
           AND table_name='fund' AND content_changed AND NOT row_count_changed AND row_delta=0
           AND previous_raw_key='raw/A' AND raw_key='raw/B'
           AND (previous_manifest).manifest_origin='reconstructed' AND (current_manifest).run_id='run-B')
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='C'
           AND rejects_changed AND NOT content_changed AND rejected_delta=1)
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='D'
           AND column_order_changed AND NOT schema_changed AND NOT content_changed)
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='F'
           AND schema_changed AND content_changed AND rejects_changed AND rejected_delta=-1)
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='G'
           AND content_changed IS NULL AND rejects_changed IS NULL AND row_delta=1 AND row_count_changed)
    THEN RAISE EXCEPTION 'Unexpected table comparison'; END IF;

    IF (SELECT count(*) FROM ops.revision_history WHERE source='audit') <> 11
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='A'
           AND table_name='extra' AND change_type='initial' AND row_delta IS NULL)
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='B'
           AND table_name='extra' AND change_type='removed' AND row_delta=-2)
       OR NOT EXISTS (SELECT FROM ops.revision_table_changes WHERE source='audit' AND version='C'
           AND table_name='extra' AND change_type='added' AND row_delta=2)
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='audit' AND version='B'
           AND tables_changed=1 AND tables_removed=1 AND row_delta=-2)
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='audit' AND version='C'
           AND tables_added=1 AND tables_changed=1 AND row_delta=2)
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='audit' AND version='E'
           AND comparison_status='compared' AND tables_unchanged=1 AND tables_changed=0)
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='audit' AND version='G'
           AND comparison_status='incomparable' AND tables_incomparable=1)
       OR (SELECT count(*) FROM ops.revision_history WHERE source='audit'
           AND comparison_status='unavailable' AND tables_removed IS NULL AND tables_added IS NULL) <> 4
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='audit' AND version='I'
           AND previous_version='H' AND comparison_status='unavailable')
    THEN RAISE EXCEPTION 'Unexpected archive comparison or skipped gap'; END IF;

    -- A warehouse still on A would incorrectly reload extra if it compared B to C.
    IF NOT EXISTS (SELECT FROM ops.compare_bronze_revisions('audit','jan','A','jan','C')
                   WHERE table_name='extra' AND change_type='unchanged' AND row_delta=0)
       OR NOT EXISTS (SELECT FROM ops.compare_bronze_revisions('audit','jan','J','jan','A')
                      WHERE table_name IS NULL AND change_type='unavailable')
       OR NOT EXISTS (SELECT FROM ops.compare_bronze_revisions('audit','jan','missing','jan','A')
                      WHERE change_type='unavailable')
    THEN RAISE EXCEPTION 'Unsafe explicit comparison'; END IF;
END $$;

-- The existing fixture loaded B and replayed it, then rolled back C. Tied downloads
-- select A in the lake. A later raw C is still awaiting publication.
UPDATE ops.ingestion_file SET bronze_at=now(), bronze_table_count=1,
    bronze_rows=CASE version WHEN 'A' THEN 0 ELSE 9 END,
    rejected_rows=CASE version WHEN 'A' THEN 0 ELSE 1 END
WHERE source='fixture' AND file_name='jan' AND version IN ('A','B');
UPDATE ops.ingestion_file SET downloaded_at=now() + interval '1 hour'
WHERE source='fixture' AND version='C';

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM ops.revision_history WHERE source='fixture' AND period='01'
                   AND version='B' AND is_current_warehouse AND NOT is_current_bronze
                   AND successful_load_count=2 AND last_loaded_at=now())
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='fixture' AND period='01'
                      AND version='A' AND is_current_bronze AND previous_version='B')
       OR NOT EXISTS (SELECT FROM ops.revision_history WHERE source='fixture' AND version='C'
                      AND is_latest_download AND NOT is_current_bronze AND NOT is_current_warehouse
                      AND successful_load_count=0 AND last_loaded_at IS NULL AND previous_version='A')
    THEN RAISE EXCEPTION 'Download, publication and warehouse state diverged'; END IF;
END $$;

-- Reused version strings must still identify distinct archives. Resolve tied
-- downloads by filename and reject explicit comparisons across periods.
INSERT INTO ops.ingestion_file (source,file_name,version,period,raw_key,sha256,size_bytes,
                                bronze_at,bronze_rows,rejected_rows,bronze_table_count)
VALUES ('tie','b','v','01','raw/b','b',1,now(),1,0,1),
       ('tie','a','v','01','raw/a','a',1,now(),1,0,1),
       ('tie','c','v','02','raw/c','c',1,now(),1,0,1);
INSERT INTO ops.bronze_table (source,file_name,version,table_name,member_name,parquet_key,
    row_count,rejected_rows,column_names,content_sha256,checksum_version,manifest_origin,run_id)
SELECT source,file_name,version,'fund','fund.csv','bronze/tie/' || file_name || '/data.parquet',
       1,0,ARRAY['id'],repeat(file_name,64),1,'live','ties'
FROM ops.ingestion_file WHERE source='tie';
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM ops.revision_history WHERE source='tie' AND file_name='a'
                   AND previous_file_name='b' AND tables_changed=1 AND revision_number=2
                   AND is_latest_download AND is_current_bronze)
       OR NOT EXISTS (SELECT FROM ops.compare_bronze_revisions('tie','a','v','c','v')
                      WHERE change_type='unavailable')
    THEN RAISE EXCEPTION 'Comparison crossed periods or confused archive keys'; END IF;

    UPDATE ops.ingestion_file SET rejected_rows=1 WHERE source='tie' AND file_name='a';
    UPDATE ops.ingestion_file SET bronze_rows=2 WHERE source='tie' AND file_name='c';
    IF (SELECT count(*) FROM ops.revision_history WHERE source='tie'
        AND comparison_status='unavailable') <> 2
    THEN RAISE EXCEPTION 'Comparison accepted inconsistent totals'; END IF;
END $$;
ROLLBACK;

-- Isolate the table audit from the parent-only fixtures above. Exercise the
-- deferred commit check explicitly before rolling the test transaction back.
BEGIN;
INSERT INTO ops.ingestion_file (source,file_name,version,period,raw_key,sha256,size_bytes,
                                bronze_at,bronze_rows,rejected_rows,bronze_table_count)
SELECT 'actions','jan',v,'01','raw/' || v,v,100,now(),n,rejects,tables
FROM (VALUES ('A',3,0,2), ('B',2,1,1), ('C',2,0,1), ('D',2,0,1), ('E',0,0,1))
     AS archives(v,n,rejects,tables);

INSERT INTO ops.bronze_table (source,file_name,version,table_name,member_name,parquet_key,
    rejects_key,row_count,rejected_rows,column_names,content_sha256,rejects_sha256,
    checksum_version,manifest_origin,run_id)
SELECT 'actions','jan',v,t,t,'bronze/actions/' || v || '/' || t || '/data.parquet',
       CASE WHEN v='B' THEN 'rejects/actions/b/rejects.json' END,n,(v='B')::int,
       ARRAY['id'],repeat(digest,64),CASE WHEN v='B' THEN repeat('f',64) END,1,'live',v
FROM (VALUES ('A','fund',2,'a'), ('A','extra',1,'e'), ('B','fund',2,'a'),
             ('C','fund',2,'a'), ('D','fund',2,'d'), ('E','fund',0,'e')) AS items(v,t,n,digest);

CREATE FUNCTION pg_temp.new_load(v text, rows_verified bigint, tables_verified int DEFAULT 1)
RETURNS bigint LANGUAGE sql AS $$
    INSERT INTO ops.warehouse_load (source,file_name,version,dagster_run_id,started_at,
        completed_at,rows_loaded,tables_loaded,load_reason)
    VALUES ('actions','jan',v,'run-' || v,now(),now(),rows_verified,tables_verified,
            CASE WHEN v='A' THEN 'initial' ELSE 'revision' END)
    RETURNING load_id
$$;

DO $$
DECLARE
    a bigint := pg_temp.new_load('A',3,2);
    b bigint;
    c bigint;
    d bigint;
    e bigint;
    bad jsonb;
    candidate ops.warehouse_load_table;
BEGIN
    IF has_table_privilege('warehouse','ops.warehouse_load_table','UPDATE,DELETE,TRUNCATE')
       OR has_table_privilege('bi_reader','ops.warehouse_load_table','SELECT')
    THEN RAISE EXCEPTION 'Unexpected table audit permissions'; END IF;

    INSERT INTO ops.warehouse_load_table VALUES
        (a,'fund','insert','initial',0,2,2,0,2,a,10),
        (a,'extra','insert','initial',0,1,1,0,1,a,3);
    BEGIN
        UPDATE ops.warehouse_load SET load_id=DEFAULT WHERE load_id=a;
        RAISE EXCEPTION 'Load identity was mutable';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        UPDATE ops.warehouse_load_table SET load_id=load_id WHERE load_id=a;
        RAISE EXCEPTION 'Table audit was mutable';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    b := pg_temp.new_load('B',2);
    INSERT INTO ops.warehouse_load_table VALUES
        (b,'fund','reuse','rejects changed',2,2,2,0,0,a,1);

    BEGIN
        SET CONSTRAINTS ops.check_load_totals IMMEDIATE;
        RAISE EXCEPTION 'Missing removal passed despite matching parent totals';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO ops.warehouse_load_table VALUES
        (b,'extra','remove','absent',1,0,0,1,0,NULL,1);

    c := pg_temp.new_load('C',2);
    candidate := (c,'fund','reuse','rejects changed',2,2,2,0,0,a,1);
    FOR bad IN SELECT value FROM jsonb_array_elements('[
        {"action":"skip"}, {"action_reason":" "}, {"verified_rows":1}, {"duration_ms":-1},
        {"rows_copied":2}, {"rows_deleted":2}, {"physical_load_id":null},
        {"table_name":"extra"}, {"table_name":"unknown"}
    ]'::jsonb || jsonb_build_array(jsonb_build_object('physical_load_id',b),
                                    jsonb_build_object('physical_load_id',c)))
    LOOP
        BEGIN
            INSERT INTO ops.warehouse_load_table SELECT * FROM jsonb_populate_record(candidate,bad);
            RAISE EXCEPTION 'Invalid audit action accepted: %', bad;
        EXCEPTION WHEN check_violation OR foreign_key_violation THEN NULL;
        END;
    END LOOP;
    INSERT INTO ops.warehouse_load_table SELECT candidate.*;
    SET CONSTRAINTS ops.check_load_totals IMMEDIATE;
    SET CONSTRAINTS ops.check_load_totals DEFERRED;
    IF NOT EXISTS (SELECT FROM ops.current_warehouse_table WHERE source='actions'
                   AND confirmed_version='C' AND physical_version='A' AND physical_load_id=a
                   AND verified_rows=2 AND rows_copied=0 AND rows_deleted=0)
    THEN RAISE EXCEPTION 'Repeated reuse lost direct physical provenance'; END IF;

    d := pg_temp.new_load('D',2);
    BEGIN
        INSERT INTO ops.warehouse_load_table VALUES (d,'fund','reuse','wrong hash',2,2,2,0,0,a,1);
        RAISE EXCEPTION 'Equal-count correction reused old content';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO ops.warehouse_load_table VALUES (d,'fund','replace','corrected',2,2,2,2,2,d,4);
    BEGIN
        e := pg_temp.new_load('D',2);
        INSERT INTO ops.warehouse_load_table VALUES (e,'fund','reuse','stale',2,2,2,0,0,a,1);
        RAISE EXCEPTION 'Superseded supplier accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        e := pg_temp.new_load('E',1);
        INSERT INTO ops.warehouse_load_table VALUES (e,'fund','clear','empty',2,0,0,2,0,NULL,1);
        SET CONSTRAINTS ops.check_load_totals IMMEDIATE;
        RAISE EXCEPTION 'Incorrect parent totals accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    IF NOT EXISTS (SELECT FROM ops.current_warehouse_table WHERE source='actions'
                   AND load_id=d AND physical_load_id=d)
    THEN RAISE EXCEPTION 'Rollback lost previous supplier'; END IF;

    e := pg_temp.new_load('E',0);
    INSERT INTO ops.warehouse_load_table VALUES (e,'fund','clear','empty',2,0,0,2,0,NULL,1);
    SET CONSTRAINTS ops.check_load_totals IMMEDIATE;
    IF NOT EXISTS (SELECT FROM ops.current_warehouse_table WHERE source='actions'
                   AND load_id=e AND verified_rows=0 AND physical_load_id IS NULL)
    THEN RAISE EXCEPTION 'Cleared table still has a supplier'; END IF;
    SET CONSTRAINTS ops.check_load_totals DEFERRED;
    BEGIN
        INSERT INTO ops.warehouse_load (source,file_name,version,dagster_run_id,started_at,
            completed_at,rows_loaded,tables_loaded,load_reason)
        VALUES ('actions','jan','A','backdated',now()-interval '1 day',now()-interval '1 day',3,2,'replay')
        RETURNING load_id INTO a;
        INSERT INTO ops.warehouse_load_table VALUES
            (a,'fund','insert','initial',0,2,2,0,2,a,1),
            (a,'extra','insert','initial',0,1,1,0,1,a,1);
        SET CONSTRAINTS ops.check_load_totals IMMEDIATE;
        RAISE EXCEPTION 'Backdated load changed historical predecessors';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;
ROLLBACK;
