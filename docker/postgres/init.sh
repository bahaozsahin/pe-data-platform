#!/bin/sh
# Cluster bootstrap only. dbmate manages warehouse objects on every Compose start.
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
