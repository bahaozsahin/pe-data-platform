-- Run as warehouse. No warehouse load is needed to record successful schema preparation.
BEGIN;
INSERT INTO ops.ingestion_file
    (source,file_name,version,period,raw_key,sha256,size_bytes,bronze_at,bronze_rows,
     rejected_rows,bronze_table_count)
SELECT 'audit','jan',v,'01','raw/' || v,v,100,now(),0,0,CASE WHEN v <> 'pending' THEN 1 END
FROM (VALUES ('A'),('B'),('pending')) AS revisions(v);

INSERT INTO ops.bronze_table
    (source,file_name,version,table_name,member_name,parquet_key,row_count,rejected_rows,
     column_names,content_sha256,checksum_version,manifest_origin,run_id)
SELECT source,file_name,version,'fund','fund.csv','bronze/audit/' || version || '/data.parquet',
       0,0,CASE WHEN version='B' THEN ARRAY['FilingID','Fund Name','Currency']
                ELSE ARRAY['FilingID','Fund Name'] END,repeat('a',64),1,'live','publication'
FROM ops.ingestion_file WHERE source='audit';

-- Override individual fields of a valid table creation without supplying generated IDs.
CREATE FUNCTION pg_temp.record_change(overrides jsonb) RETURNS void LANGUAGE sql AS $$
    INSERT INTO ops.warehouse_schema_change
        (source,file_name,version,table_name,physical_table_name,change_type,column_name,
         object_name,change_details,dagster_run_id,duration_ms)
    SELECT source,file_name,version,table_name,physical_table_name,change_type,column_name,
           object_name,change_details,dagster_run_id,duration_ms
    FROM jsonb_populate_record(NULL::ops.warehouse_schema_change, '{
        "source":"audit","file_name":"jan","version":"A","table_name":"fund",
        "physical_table_name":"audit__fund","change_type":"create_table",
        "object_name":"audit__fund","dagster_run_id":"prepare","duration_ms":1,
        "change_details":{"source_columns":["FilingID","Fund Name"],"source_type":"text",
                          "lineage_columns":["_source_file","_source_version","_period"]}
    }'::jsonb || overrides)
$$;

DO $$
DECLARE
    bad jsonb;
    add_currency jsonb := '{
        "version":"B","change_type":"add_column","column_name":"Currency","object_name":"Currency",
        "change_details":{"column":"Currency","data_type":"text","nullable":true}
    }';
    period_index jsonb := '{
        "change_type":"create_index","object_name":"audit_fund_period_idx",
        "change_details":{"method":"btree","columns":["_period"],"unique":false}
    }';
BEGIN
    IF has_table_privilege('warehouse','ops.warehouse_schema_change','UPDATE,DELETE,TRUNCATE')
       OR has_table_privilege('warehouse','ops.bronze_table','UPDATE,DELETE,TRUNCATE')
       OR has_table_privilege('bi_reader','ops.warehouse_schema_change','SELECT')
    THEN RAISE EXCEPTION 'Unexpected schema audit permissions'; END IF;

    FOR bad IN SELECT value FROM jsonb_array_elements('[
        {"version":"missing"},
        {"table_name":"other","physical_table_name":"audit__other","object_name":"audit__other"}
    ]') LOOP
        BEGIN
            PERFORM pg_temp.record_change(bad);
            RAISE EXCEPTION 'Orphaned schema event accepted: %', bad;
        EXCEPTION WHEN foreign_key_violation THEN NULL;
        END;
    END LOOP;

    FOR bad IN SELECT value FROM jsonb_array_elements('[
        {"change_type":"drop_table"}, {"dagster_run_id":" "}, {"duration_ms":-1},
        {"version":"pending"}, {"physical_table_name":"wrong"}, {"object_name":"wrong"},
        {"column_name":"FilingID"}, {"change_details":[]}, {"change_details":{}},
        {"change_details":{"source_columns":["Fund Name","FilingID"],"source_type":"text",
                           "lineage_columns":["_source_file","_source_version","_period"]}}
    ]'::jsonb || jsonb_build_array(
        add_currency || '{"version":"A"}',
        add_currency || '{"column_name":null}',
        add_currency || '{"object_name":"wrong"}',
        jsonb_set(add_currency,'{change_details,nullable}','false'),
        jsonb_set(add_currency,'{change_details,data_type}','"integer"'),
        period_index || '{"object_name":" "}',
        period_index || jsonb_build_object('object_name',
            repeat('x',current_setting('max_identifier_length')::int + 1)),
        period_index || '{"object_name":"audit__fund"}',
        period_index || '{"column_name":"_period"}',
        jsonb_set(period_index,'{change_details,unique}','true'),
        jsonb_set(period_index,'{change_details,columns}','["FilingID"]')
    )) LOOP
        BEGIN
            PERFORM pg_temp.record_change(bad);
            RAISE EXCEPTION 'Invalid schema event accepted: %', bad;
        EXCEPTION WHEN check_violation THEN NULL;
        END;
    END LOOP;

    -- An audit failure must roll back the DDL and any earlier event in the transaction.
    BEGIN
        CREATE TABLE bronze.audit__fund (
            "FilingID" text, "Fund Name" text,
            _source_file text NOT NULL, _source_version text NOT NULL, _period text NOT NULL
        );
        PERFORM pg_temp.record_change('{}');
        PERFORM pg_temp.record_change(period_index || '{"duration_ms":-1}');
        RAISE EXCEPTION 'Invalid second event accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    IF to_regclass('bronze.audit__fund') IS NOT NULL
       OR EXISTS (SELECT FROM ops.warehouse_schema_change WHERE source='audit')
    THEN RAISE EXCEPTION 'Schema preparation rollback was incomplete'; END IF;

    -- A pre-existing table may receive its first managed column before any load.
    BEGIN
        PERFORM pg_temp.record_change(add_currency);
        PERFORM pg_temp.record_change('{}');
        RAISE EXCEPTION 'Creation after a column addition was accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    PERFORM pg_temp.record_change('{}');
    PERFORM pg_temp.record_change(period_index);
    PERFORM pg_temp.record_change(add_currency);

    FOR bad IN SELECT value FROM jsonb_array_elements(jsonb_build_array(
        '{}'::jsonb, add_currency, period_index || '{"version":"B"}',
        period_index || '{"object_name":"different_name"}',
        add_currency || '{"column_name":"FilingID","object_name":"FilingID",
            "change_details":{"column":"FilingID","data_type":"text","nullable":true}}'
    )) LOOP
        BEGIN
            PERFORM pg_temp.record_change(bad);
            RAISE EXCEPTION 'Duplicate schema event accepted: %', bad;
        EXCEPTION WHEN unique_violation THEN NULL;
        END;
    END LOOP;

    BEGIN
        UPDATE ops.bronze_table SET run_id='rewrite' WHERE source='audit';
        RAISE EXCEPTION 'Manifest was mutable';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        UPDATE ops.warehouse_schema_change SET duration_ms=2 WHERE source='audit';
        RAISE EXCEPTION 'Schema audit was mutable';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    IF (SELECT count(*) FROM ops.warehouse_schema_change c JOIN ops.bronze_table t
        USING (source,file_name,version,table_name)
        WHERE c.source='audit' AND t.run_id='publication' AND c.dagster_run_id='prepare'
          AND c.applied_at IS NOT NULL AND c.change_id IS NOT NULL) <> 3
    THEN RAISE EXCEPTION 'Missing schema event or provenance'; END IF;
END $$;
ROLLBACK;
