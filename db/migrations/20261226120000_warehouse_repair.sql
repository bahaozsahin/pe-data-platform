-- migrate:up
SET LOCAL lock_timeout = '2s';

ALTER TABLE ops.warehouse_load
    DROP CONSTRAINT warehouse_load_load_reason_check,
    ADD CONSTRAINT warehouse_load_load_reason_check
        CHECK (load_reason IN ('initial', 'revision', 'replay', 'repair'));

-- A damaged period can hold more or fewer rows than its audit. Record the actual deletes.
ALTER TABLE ops.warehouse_load_table
    DROP CONSTRAINT warehouse_load_table_check2,
    ADD CONSTRAINT warehouse_load_table_rows_deleted_matches_check
        CHECK (rows_deleted = CASE
            WHEN action = 'reuse' THEN 0
            WHEN action_reason = 'forced_repair' THEN rows_deleted
            ELSE previous_row_count END);

-- migrate:down
DO $$
BEGIN
    RAISE EXCEPTION 'Repair loads may exist in the audit history. Apply a forward migration.';
END $$;
