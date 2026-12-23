from pe_platform.warehouse.catalog import inspect_catalog


def test_postgres_definitions(connect):
    with connect() as conn, conn.transaction(force_rollback=True):
        conn.execute("""
            CREATE TABLE bronze.probe (
                " Name" text, "A""B" text, amount integer, _period text NOT NULL,
                x text DEFAULT '', y text GENERATED ALWAYS AS (x) STORED
            );
            CREATE INDEX valid ON bronze.probe (_period);
            CREATE INDEX filtered ON bronze.probe (_period) WHERE x IS NULL;
            CREATE INDEX included ON bronze.probe (_period) INCLUDE (x);
            CREATE INDEX expr ON bronze.probe (lower(_period));
            CREATE INDEX other ON bronze.probe (x);
            CREATE INDEX hashed ON bronze.probe USING hash (_period);
            CREATE UNIQUE INDEX unique_period ON bronze.probe (_period);
            CREATE VIEW bronze.occupied AS SELECT x FROM bronze.probe
        """)
        catalog = inspect_catalog(conn)
        assert catalog.relations["occupied"] == "v"
        assert catalog.columns["probe"] == {
            " Name": "text", 'A"B': "text", "amount": "integer", "_period": "text NOT NULL",
            "x": "text DEFAULT", "y": "text GENERATED",
        }
        assert catalog.indexes["probe"] == {
            "valid": True, "filtered": False, "included": False, "expr": False,
            "other": False, "hashed": False, "unique_period": False,
        }
