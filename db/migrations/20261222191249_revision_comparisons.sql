-- migrate:up
SET LOCAL lock_timeout = '2s';

-- Both previous identifiers NULL request a baseline. A gap returns one unavailable
-- row with no table name, never a misleading set of additions or removals.
CREATE FUNCTION ops.compare_bronze_revisions(
    p_source text, p_previous_file text, p_previous_version text, p_file text, p_version text
) RETURNS TABLE (
    table_name text, change_type text,
    previous_rows bigint, row_count bigint, row_delta bigint,
    previous_rejected_rows bigint, rejected_rows bigint, rejected_delta bigint,
    content_changed boolean, schema_changed boolean, column_order_changed boolean,
    rejects_changed boolean, row_count_changed boolean,
    previous_manifest ops.bronze_table, current_manifest ops.bronze_table
) LANGUAGE sql STABLE ROWS 100 AS $$
    WITH valid AS (
        SELECT f.file_name, f.version, f.period
        FROM ops.ingestion_file f JOIN ops.bronze_table t USING (source, file_name, version)
        WHERE f.source = p_source AND (f.file_name, f.version) IN
              ((p_previous_file, p_previous_version), (p_file, p_version))
        GROUP BY f.source, f.file_name, f.version
        HAVING count(*) = f.bronze_table_count AND sum(t.row_count) = f.bronze_rows
           AND sum(t.rejected_rows) = f.rejected_rows
    ), pair AS (
        SELECT p_previous_file IS NULL AND p_previous_version IS NULL AS baseline,
               EXISTS (
                   SELECT FROM valid n LEFT JOIN valid p ON p.period = n.period
                       AND (p.file_name, p.version) = (p_previous_file, p_previous_version)
                   WHERE (n.file_name, n.version) = (p_file, p_version)
                     AND (p.file_name IS NOT NULL OR
                          (p_previous_file IS NULL AND p_previous_version IS NULL))
               ) AS available
    ), tables AS (
        SELECT coalesce(p.table_name, n.table_name) AS name, p.entry AS old, n.entry AS new
        FROM (SELECT t.table_name, t AS entry FROM ops.bronze_table t
              WHERE (source, file_name, version) = (p_source, p_previous_file, p_previous_version)) p
        FULL JOIN (SELECT t.table_name, t AS entry FROM ops.bronze_table t
                   WHERE (source, file_name, version) = (p_source, p_file, p_version)) n
            USING (table_name)
    ), flags AS (
        SELECT *, (old).checksum_version = (new).checksum_version AS compatible,
               (old).column_names <@ (new).column_names AND
               (old).column_names @> (new).column_names AS same_columns,
               (old).row_count <> (new).row_count AS count_diff
        FROM pair LEFT JOIN tables ON available
    ), differences AS (
        SELECT *,
               CASE WHEN compatible THEN (old).content_sha256 <> (new).content_sha256 END AS data_diff,
               CASE WHEN compatible THEN (old).rejects_sha256 IS DISTINCT FROM (new).rejects_sha256
                    OR (old).rejected_rows <> (new).rejected_rows END AS reject_diff,
               same_columns AND (old).column_names <> (new).column_names AS order_diff
        FROM flags
    )
    SELECT name, CASE
               WHEN NOT available THEN 'unavailable'
               WHEN baseline THEN 'initial'
               WHEN (old).table_name IS NULL THEN 'added'
               WHEN (new).table_name IS NULL THEN 'removed'
               WHEN NOT compatible THEN 'incomparable'
               WHEN data_diff OR reject_diff OR count_diff OR NOT same_columns OR order_diff
                   THEN 'changed'
               ELSE 'unchanged' END,
           (old).row_count, (new).row_count,
           CASE WHEN available AND NOT baseline
                THEN coalesce((new).row_count, 0) - coalesce((old).row_count, 0) END,
           (old).rejected_rows, (new).rejected_rows,
           CASE WHEN available AND NOT baseline
                THEN coalesce((new).rejected_rows, 0) - coalesce((old).rejected_rows, 0) END,
           data_diff, NOT same_columns, order_diff, reject_diff, count_diff, old, new
    FROM differences
$$;

-- Order all observations before checking publication. Reverse both tie breakers
-- from current_bronze_revision because this window runs oldest first.
CREATE VIEW ops.revision_table_changes AS
WITH ordered AS (
    SELECT source, period, file_name, version, raw_key, downloaded_at,
           row_number() OVER w AS revision_number, lead(version) OVER w IS NULL AS is_latest_download,
           lag(file_name) OVER w AS previous_file_name, lag(version) OVER w AS previous_version,
           lag(raw_key) OVER w AS previous_raw_key, lag(downloaded_at) OVER w AS previous_downloaded_at
    FROM ops.ingestion_file
    WINDOW w AS (PARTITION BY source, period ORDER BY downloaded_at, file_name DESC, version DESC)
)
SELECT o.*, d.*
FROM ordered o CROSS JOIN LATERAL ops.compare_bronze_revisions(
    o.source, o.previous_file_name, o.previous_version, o.file_name, o.version
) d;

CREATE VIEW ops.revision_history AS
WITH summary AS (
    SELECT source, period, file_name, version, revision_number, is_latest_download,
           previous_file_name, previous_version,
           CASE WHEN bool_or(change_type = 'unavailable') THEN 'unavailable'
                WHEN previous_version IS NULL THEN 'initial'
                WHEN bool_or(change_type = 'incomparable') THEN 'incomparable'
                ELSE 'compared' END AS comparison_status,
           count(*) FILTER (WHERE change_type = 'added') AS added,
           count(*) FILTER (WHERE change_type = 'removed') AS removed,
           count(*) FILTER (WHERE change_type = 'changed') AS changed,
           count(*) FILTER (WHERE change_type = 'unchanged') AS unchanged,
           count(*) FILTER (WHERE change_type = 'incomparable') AS incomparable
    FROM ops.revision_table_changes
    GROUP BY source, period, file_name, version, revision_number, is_latest_download,
             previous_file_name, previous_version
), loads AS (
    SELECT source, file_name, version, count(*) AS successful_load_count,
           max(completed_at) AS last_loaded_at
    FROM ops.warehouse_load GROUP BY source, file_name, version
)
SELECT f.source, f.period, s.revision_number, s.comparison_status,
       s.previous_file_name, s.previous_version, f.file_name, f.version,
       p.raw_key AS previous_raw_key, f.raw_key, p.sha256 AS previous_sha256, f.sha256,
       p.source_modified_at AS previous_source_modified_at, f.source_modified_at,
       p.downloaded_at AS previous_downloaded_at, f.downloaded_at,
       p.bronze_at AS previous_bronze_at, f.bronze_at,
       p.bronze_rows AS previous_rows, f.bronze_rows,
       CASE WHEN s.comparison_status <> 'unavailable' THEN f.bronze_rows - p.bronze_rows END AS row_delta,
       p.rejected_rows AS previous_rejected_rows, f.rejected_rows,
       CASE WHEN s.comparison_status <> 'unavailable'
            THEN f.rejected_rows - p.rejected_rows END AS rejected_delta,
       f.bronze_table_count,
       CASE WHEN s.comparison_status <> 'unavailable' THEN s.added END AS tables_added,
       CASE WHEN s.comparison_status <> 'unavailable' THEN s.removed END AS tables_removed,
       CASE WHEN s.comparison_status <> 'unavailable' THEN s.changed END AS tables_changed,
       CASE WHEN s.comparison_status <> 'unavailable' THEN s.unchanged END AS tables_unchanged,
       CASE WHEN s.comparison_status <> 'unavailable' THEN s.incomparable END AS tables_incomparable,
       s.is_latest_download, b.version IS NOT NULL AS is_current_bronze,
       w.version IS NOT NULL AS is_current_warehouse,
       l.last_loaded_at, coalesce(l.successful_load_count, 0) AS successful_load_count
FROM summary s JOIN ops.ingestion_file f USING (source, period, file_name, version)
LEFT JOIN ops.ingestion_file p ON (p.source, p.file_name, p.version) =
    (s.source, s.previous_file_name, s.previous_version)
LEFT JOIN ops.current_bronze_revision b ON (b.source, b.file_name, b.version) =
    (s.source, s.file_name, s.version)
LEFT JOIN ops.current_warehouse_revision w ON (w.source, w.file_name, w.version) =
    (s.source, s.file_name, s.version)
LEFT JOIN loads l ON (l.source, l.file_name, l.version) = (s.source, s.file_name, s.version);

-- migrate:down
DROP VIEW ops.revision_history;
DROP VIEW ops.revision_table_changes;
DROP FUNCTION ops.compare_bronze_revisions(text, text, text, text, text);
