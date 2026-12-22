-- migrate:up
SET LOCAL lock_timeout = '2s';

-- Foreign-key checks take FOR KEY SHARE on the referenced manifest as its
-- owner. Allow the column privilege needed for that lock, but no actual update.
CREATE FUNCTION ops.reject_manifest_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Bronze manifests are append-only' USING ERRCODE = '42501';
END $$;
CREATE TRIGGER reject_manifest_update BEFORE UPDATE ON ops.bronze_table
FOR EACH STATEMENT EXECUTE FUNCTION ops.reject_manifest_update();
GRANT UPDATE (run_id) ON ops.bronze_table TO warehouse;

-- Schema preparation can commit before there is a successful warehouse load.
CREATE TABLE ops.warehouse_schema_change (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source text NOT NULL CHECK (source ~ '[^[:space:]]'),
    file_name text NOT NULL CHECK (file_name ~ '[^[:space:]]'),
    version text NOT NULL CHECK (version ~ '[^[:space:]]'),
    table_name text NOT NULL CHECK (table_name ~ '[^[:space:]]'),
    physical_table_name text NOT NULL CHECK (
        physical_table_name = source || '__' || table_name
        AND octet_length(physical_table_name) <= current_setting('max_identifier_length')::int
    ),
    change_type text NOT NULL CHECK (change_type IN ('create_table','add_column','create_index')),
    column_name text,
    object_name text NOT NULL CHECK (
        object_name ~ '[^[:space:]]'
        AND octet_length(object_name) <= current_setting('max_identifier_length')::int
    ),
    change_details jsonb NOT NULL CHECK (jsonb_typeof(change_details) = 'object'),
    dagster_run_id text NOT NULL CHECK (dagster_run_id ~ '[^[:space:]]'),
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(applied_at)),
    duration_ms bigint NOT NULL CHECK (duration_ms >= 0),
    FOREIGN KEY (source, file_name, version, table_name)
        REFERENCES ops.bronze_table (source, file_name, version, table_name),
    CHECK (CASE change_type
        WHEN 'create_table' THEN column_name IS NULL AND object_name = physical_table_name
        WHEN 'add_column' THEN column_name IS NOT NULL AND object_name = column_name
            AND change_details = jsonb_build_object(
                'column', column_name, 'data_type', 'text', 'nullable', true)
        WHEN 'create_index' THEN column_name IS NULL AND object_name <> physical_table_name
            AND change_details = '{"method":"btree","columns":["_period"],"unique":false}'::jsonb
    END)
);

-- All managed relations share the bronze namespace across periods and revisions.
CREATE UNIQUE INDEX warehouse_schema_relation_once ON ops.warehouse_schema_change (object_name)
    WHERE change_type IN ('create_table','create_index');
CREATE UNIQUE INDEX warehouse_schema_column_once ON ops.warehouse_schema_change
    (physical_table_name, column_name) WHERE change_type = 'add_column';
CREATE UNIQUE INDEX warehouse_schema_period_index_once ON ops.warehouse_schema_change
    (physical_table_name) WHERE change_type = 'create_index';

CREATE FUNCTION ops.check_schema_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    headers text[];
    published boolean;
BEGIN
    SELECT t.column_names, f.bronze_table_count IS NOT NULL INTO headers, published
    FROM ops.bronze_table t JOIN ops.ingestion_file f USING (source, file_name, version)
    WHERE (t.source, t.file_name, t.version, t.table_name) =
          (NEW.source, NEW.file_name, NEW.version, NEW.table_name);
    IF NOT FOUND THEN
        RETURN NEW; -- The foreign key reports the missing manifest.
    END IF;
    IF NOT published THEN
        RAISE EXCEPTION 'Schema event requires a published manifest' USING ERRCODE = '23514';
    END IF;

    IF NEW.change_type = 'create_table' THEN
        IF NEW.change_details IS DISTINCT FROM jsonb_build_object(
            'source_columns', headers, 'source_type', 'text',
            'lineage_columns', ARRAY['_source_file','_source_version','_period']
        ) THEN
            RAISE EXCEPTION 'Table definition differs from manifest' USING ERRCODE = '23514';
        END IF;
        -- An earlier column or index event also establishes that the table existed.
        IF EXISTS (SELECT FROM ops.warehouse_schema_change
                   WHERE physical_table_name = NEW.physical_table_name) THEN
            RAISE EXCEPTION 'Table already established' USING ERRCODE = '23505';
        END IF;
    ELSIF NEW.change_type = 'add_column' THEN
        IF NOT NEW.column_name = ANY(headers) THEN
            RAISE EXCEPTION 'Column absent from manifest' USING ERRCODE = '23514';
        END IF;
        IF EXISTS (
            SELECT FROM ops.warehouse_schema_change c
            WHERE c.change_type = 'create_table' AND c.object_name = NEW.physical_table_name
              AND (c.change_details -> 'source_columns') ? NEW.column_name
        ) THEN
            RAISE EXCEPTION 'Column already present at table creation' USING ERRCODE = '23505';
        END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER check_schema_change BEFORE INSERT ON ops.warehouse_schema_change
FOR EACH ROW EXECUTE FUNCTION ops.check_schema_change();
REVOKE UPDATE, DELETE, TRUNCATE ON ops.warehouse_schema_change FROM warehouse;

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'Dropping schema history would lose audit evidence. Apply a forward migration.';
END $$;
