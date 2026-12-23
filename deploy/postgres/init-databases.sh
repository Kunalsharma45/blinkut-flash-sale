#!/usr/bin/env bash
set -euo pipefail

create_isolated_db() {
  local db_name="$1"
  local db_user="$2"
  local db_pass="$3"

  echo "Provisioning isolated database '${db_name}' for user '${db_user}'..."

  psql -v ON_ERROR_STOP=1 \
    --username "${POSTGRES_USER}" \
    --dbname "${POSTGRES_DB}" \
    -v db_user="${db_user}" \
    -v db_pass="${db_pass}" <<'EOSQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE', :'db_user', :'db_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'db_user')
\gexec
EOSQL

  psql -v ON_ERROR_STOP=1 \
    --username "${POSTGRES_USER}" \
    --dbname "${POSTGRES_DB}" \
    -v db_name="${db_name}" \
    -v db_user="${db_user}" <<'EOSQL'
SELECT format('CREATE DATABASE %I OWNER %I', :'db_name', :'db_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db_name')
\gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'db_name')
\gexec
SELECT format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO %I', :'db_name', :'db_user')
\gexec
EOSQL

  psql -v ON_ERROR_STOP=1 \
    --username "${POSTGRES_USER}" \
    --dbname "${db_name}" \
    -v db_user="${db_user}" <<'EOSQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT ALL ON SCHEMA public TO %I', :'db_user')
\gexec
EOSQL
}

create_isolated_db "${INVENTORY_DB_NAME}" "${INVENTORY_DB_USER}" "${INVENTORY_DB_PASSWORD}"
create_isolated_db "${CHECKOUT_DB_NAME}" "${CHECKOUT_DB_USER}" "${CHECKOUT_DB_PASSWORD}"
create_isolated_db "${CATALOG_DB_NAME}" "${CATALOG_DB_USER}" "${CATALOG_DB_PASSWORD}"
create_isolated_db "${PAYMENT_MOCK_DB_NAME}" "${PAYMENT_MOCK_DB_USER}" "${PAYMENT_MOCK_DB_PASSWORD}"
create_isolated_db "${NOTIFICATION_DB_NAME}" "${NOTIFICATION_DB_USER}" "${NOTIFICATION_DB_PASSWORD}"

echo "All 5 isolated Blinkut databases provisioned."
