#!/bin/sh
# Creates or updates the read-only role that Grafana uses. Safe to run repeatedly.
# Connection settings come from the PG* variables, the password from GRAFANA_DB_PASSWORD.
set -eu

psql -v ON_ERROR_STOP=1 --quiet <<'SQL'
\getenv reader_password GRAFANA_DB_PASSWORD

SELECT 'CREATE ROLE grafana_reader'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_reader') \gexec

ALTER ROLE grafana_reader WITH LOGIN PASSWORD :'reader_password';
ALTER ROLE grafana_reader SET default_transaction_read_only = on;
ALTER ROLE grafana_reader SET statement_timeout = '10s';

SELECT format('GRANT CONNECT ON DATABASE %I TO grafana_reader', current_database()) \gexec
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
-- Spark creates wiki_stats_1m later, so tables created by this user from now on are covered too.
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
SQL

echo "grafana_reader is ready"
