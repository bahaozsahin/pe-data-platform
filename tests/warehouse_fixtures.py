"""Published revisions and audit evidence in the disposable warehouse."""


def publish(connect, source, version, tables, *, period="01", counts=None):
    counts = counts or {}
    with connect() as conn:
        conn.execute("""
            INSERT INTO ops.ingestion_file
                (source,file_name,version,period,raw_key,sha256,size_bytes,downloaded_at,
                 bronze_at,bronze_table_count,bronze_rows,rejected_rows)
            VALUES (%s,'jan',%s,%s,'raw','zip',1,clock_timestamp(),now(),%s,%s,0)
        """, (source, version, period, len(tables), sum(counts.values())))
        for name, headers in tables.items():
            conn.execute("""
                INSERT INTO ops.bronze_table
                    (source,file_name,version,table_name,member_name,parquet_key,row_count,
                     rejected_rows,column_names,content_sha256,checksum_version,manifest_origin,run_id)
                VALUES (%s,'jan',%s,%s,'member',%s,%s,0,%s,repeat('a',64),1,'live','publish')
            """, (source, version, name, f"bronze/{source}/{version}/{name}/data.parquet",
                  counts.get(name, 0), headers))


def events(connect, source):
    with connect() as conn:
        return conn.execute("""
            SELECT * FROM ops.warehouse_schema_change WHERE source=%s ORDER BY change_id
        """, (source,)).fetchall()
