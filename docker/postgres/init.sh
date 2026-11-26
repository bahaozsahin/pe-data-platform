#!/bin/sh
# Runs once, when the Postgres volume is first created.
set -e
psql -v ON_ERROR_STOP=1 -U postgres <<SQL
CREATE ROLE warehouse LOGIN PASSWORD '$WAREHOUSE_PASSWORD';
CREATE ROLE dagster LOGIN PASSWORD '$DAGSTER_DB_PASSWORD';
CREATE ROLE superset LOGIN PASSWORD '$SUPERSET_DB_PASSWORD';
CREATE ROLE bi_reader LOGIN PASSWORD '$BI_READER_PASSWORD';
CREATE DATABASE warehouse OWNER warehouse;
CREATE DATABASE dagster OWNER dagster;
CREATE DATABASE superset OWNER superset;
SQL
psql -v ON_ERROR_STOP=1 -U postgres -d warehouse <<SQL
CREATE SCHEMA ops AUTHORIZATION warehouse;
CREATE SCHEMA marts AUTHORIZATION warehouse;
GRANT USAGE ON SCHEMA marts TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE warehouse IN SCHEMA marts GRANT SELECT ON TABLES TO bi_reader;
CREATE TABLE ops.ingestion_file (
  source text NOT NULL,
  file_name text NOT NULL,
  version text NOT NULL,          -- upstream revision marker
  period text NOT NULL,
  raw_key text NOT NULL,
  sha256 text NOT NULL,
  size_bytes bigint NOT NULL,
  downloaded_at timestamptz NOT NULL DEFAULT now(),
  bronze_at timestamptz,
  bronze_rows bigint,
  rejected_rows bigint,
  PRIMARY KEY (source, file_name, version)
);
ALTER TABLE ops.ingestion_file OWNER TO warehouse;
SQL
