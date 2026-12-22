-- migrate:up
SET LOCAL lock_timeout = '2s';

CREATE TABLE ops.warehouse_load_table (
    load_id bigint NOT NULL REFERENCES ops.warehouse_load (load_id),
    table_name text NOT NULL CHECK (btrim(table_name) <> ''),
    action text NOT NULL CHECK (action IN ('insert','replace','reuse','remove','clear')),
    action_reason text NOT NULL CHECK (btrim(action_reason) <> ''),
    previous_row_count bigint NOT NULL CHECK (previous_row_count >= 0),
    expected_rows bigint NOT NULL CHECK (expected_rows >= 0),
    verified_rows bigint NOT NULL CHECK (verified_rows = expected_rows),
    rows_deleted bigint NOT NULL CHECK (rows_deleted >= 0),
    rows_copied bigint NOT NULL CHECK (rows_copied >= 0),
    physical_load_id bigint,
    duration_ms bigint NOT NULL CHECK (duration_ms >= 0),
    PRIMARY KEY (load_id, table_name),
    FOREIGN KEY (physical_load_id, table_name)
        REFERENCES ops.warehouse_load_table (load_id, table_name),
    CHECK (CASE action
        WHEN 'insert' THEN previous_row_count = 0
        WHEN 'replace' THEN verified_rows > 0
        WHEN 'reuse' THEN previous_row_count = verified_rows
        ELSE verified_rows = 0 END),
    CHECK (rows_deleted = CASE WHEN action = 'reuse' THEN 0 ELSE previous_row_count END),
    CHECK (rows_copied = CASE WHEN action = 'reuse' THEN 0 ELSE verified_rows END),
    CHECK (CASE
        WHEN verified_rows = 0 THEN physical_load_id IS NULL
        WHEN action = 'reuse' THEN physical_load_id IS NOT NULL AND physical_load_id <> load_id
        ELSE physical_load_id IS NOT DISTINCT FROM load_id END)
);
REVOKE UPDATE, DELETE, TRUNCATE ON ops.warehouse_load_table FROM warehouse;

-- The owner also runs the loader. PostgreSQL's foreign-key probe uses FOR KEY
-- SHARE, which needs UPDATE on at least one column. Reject actual UPDATEs.
CREATE FUNCTION ops.reject_load_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Warehouse load history is append-only' USING ERRCODE = '42501';
END $$;
CREATE TRIGGER reject_load_update BEFORE UPDATE ON ops.warehouse_load
FOR EACH STATEMENT EXECUTE FUNCTION ops.reject_load_update();
CREATE TRIGGER reject_load_update BEFORE UPDATE ON ops.warehouse_load_table
FOR EACH STATEMENT EXECUTE FUNCTION ops.reject_load_update();
GRANT UPDATE (load_id) ON ops.warehouse_load, ops.warehouse_load_table TO warehouse;

-- Use warehouse completion order, including replays and skipped lake revisions.
CREATE FUNCTION ops.expected_load_tables(p_load_id bigint)
RETURNS TABLE (table_name text, previous_rows bigint, expected_rows bigint,
               can_reuse boolean, previous_physical_load_id bigint)
LANGUAGE sql STABLE AS $$
    SELECT d.table_name, d.previous_rows, d.row_count,
           NOT d.content_changed AND NOT d.schema_changed AND NOT d.row_count_changed,
           t.physical_load_id
    FROM ops.warehouse_load l JOIN ops.ingestion_file f USING (source, file_name, version)
    LEFT JOIN LATERAL (
        SELECT w.load_id, w.file_name, w.version
        FROM ops.warehouse_load w JOIN ops.ingestion_file a USING (source, file_name, version)
        WHERE w.source = l.source AND a.period = f.period
          AND (w.completed_at, w.load_id) < (l.completed_at, l.load_id)
        ORDER BY w.completed_at DESC, w.load_id DESC LIMIT 1
    ) p ON true
    CROSS JOIN LATERAL ops.compare_bronze_revisions(
        l.source, p.file_name, p.version, l.file_name, l.version
    ) d
    LEFT JOIN ops.warehouse_load_table t ON (t.load_id, t.table_name) = (p.load_id, d.table_name)
    WHERE l.load_id = p_load_id AND d.change_type <> 'unavailable'
$$;

-- Validate one batch at a time. A later INSERT cannot append an unrelated action.
CREATE FUNCTION ops.check_load_actions() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    id bigint;
    invalid_table text;
BEGIN
    FOR id IN SELECT DISTINCT load_id FROM actions LOOP
        SELECT a.table_name INTO invalid_table
        FROM actions a LEFT JOIN ops.expected_load_tables(id) e USING (table_name)
        WHERE a.load_id = id AND (
            e.table_name IS NULL
            OR a.previous_row_count <> coalesce(e.previous_rows, 0)
            OR a.expected_rows <> coalesce(e.expected_rows, 0)
            OR (a.action = 'insert') <> (e.previous_rows IS NULL)
            OR (a.action = 'remove') <> (e.expected_rows IS NULL)
            OR (a.action = 'reuse' AND (e.can_reuse IS NOT TRUE
                OR a.physical_load_id IS DISTINCT FROM e.previous_physical_load_id))
        ) LIMIT 1;
        IF FOUND THEN
            RAISE EXCEPTION 'Invalid action or provenance for load %, table %', id, invalid_table
                USING ERRCODE = '23514';
        END IF;
    END LOOP;
    RETURN NULL;
END $$;

CREATE TRIGGER check_load_actions AFTER INSERT ON ops.warehouse_load_table
REFERENCING NEW TABLE AS actions FOR EACH STATEMENT EXECUTE FUNCTION ops.check_load_actions();

-- The loader writes the parent first. Require the full union of tables at commit,
-- but count only tables present in the incoming archive towards tables_loaded.
CREATE FUNCTION ops.check_load_totals() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Replays receive a new completion time. Backdating would change the
    -- predecessor of an already audited load.
    IF EXISTS (
        SELECT FROM ops.warehouse_load w JOIN ops.ingestion_file f USING (source,file_name,version)
        JOIN ops.ingestion_file n ON (n.source,n.file_name,n.version) =
            (NEW.source,NEW.file_name,NEW.version)
        WHERE w.source = NEW.source AND f.period = n.period
          AND w.load_id < NEW.load_id AND w.completed_at > NEW.completed_at
    ) THEN
        RAISE EXCEPTION 'Backdated warehouse load %', NEW.load_id USING ERRCODE = '23514';
    END IF;
    IF NOT EXISTS (
        SELECT FROM ops.warehouse_load_table a WHERE a.load_id = NEW.load_id
        HAVING count(*) = (SELECT count(*) FROM ops.expected_load_tables(NEW.load_id))
           AND count(*) FILTER (WHERE action <> 'remove') = NEW.tables_loaded
           AND sum(verified_rows) = NEW.rows_loaded
    ) THEN
        RAISE EXCEPTION 'Incomplete table audit or incorrect totals for load %', NEW.load_id
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER check_load_totals AFTER INSERT ON ops.warehouse_load
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ops.check_load_totals();

CREATE VIEW ops.current_warehouse_table AS
SELECT w.source, w.period, a.*, w.file_name AS confirmed_file, w.version AS confirmed_version,
       p.file_name AS physical_file, p.version AS physical_version
FROM ops.current_warehouse_revision w JOIN ops.warehouse_load_table a USING (load_id)
LEFT JOIN ops.warehouse_load p ON p.load_id = a.physical_load_id
WHERE a.action <> 'remove';

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'Dropping table load history would lose provenance. Apply a forward migration.';
END $$;
