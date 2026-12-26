#!/bin/sh
# Creates or updates the read-only roles of Grafana and the API. Safe to run repeatedly.
# Runs in two places: as a Postgres init script on a new volume, and in the db-roles job on every `up`.
# Connection settings come from the PG* variables, the passwords from *_DB_PASSWORD.
#
# Must connect as the user that creates the tables (Flyway and Spark use the same one), because
# ALTER DEFAULT PRIVILEGES only affects tables created later by the user who runs it.

# In a subshell, because Postgres sources init scripts that are not marked executable.
(
set -eu

create_reader() {
  READER_ROLE="$1" READER_PASSWORD="$2" psql -v ON_ERROR_STOP=1 --quiet <<'SQL'
\getenv role READER_ROLE
\getenv password READER_PASSWORD

SELECT format('CREATE ROLE %I', :'role')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'role') \gexec

ALTER ROLE :"role" WITH LOGIN PASSWORD :'password';
ALTER ROLE :"role" SET default_transaction_read_only = on;
ALTER ROLE :"role" SET statement_timeout = '10s';

SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'role') \gexec
GRANT USAGE ON SCHEMA public TO :"role";
-- Tables created from now on, then the ones that already exist.
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO :"role";
GRANT SELECT ON ALL TABLES IN SCHEMA public TO :"role";
SQL
  echo "$1 is ready"
}

create_reader grafana_reader "$GRAFANA_DB_PASSWORD"
create_reader api_reader "$API_DB_PASSWORD"
)
