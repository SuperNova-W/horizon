#!/usr/bin/env bash
# Prepare an empty Horizon database: roles for the read API, then the Horizon schema.
# Idempotent; safe to re-run after `git pull` to apply additive schema changes.
set -euo pipefail
cd "$(dirname "$0")"
docker compose up -d --wait db
psql() { docker compose exec -T db psql -U horizon -d horizon -X -q -v ON_ERROR_STOP=1 "$@"; }
psql -v api_pw="$(cat secrets/api_password)" <<'SQL'
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='anon') THEN CREATE ROLE anon NOLOGIN; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='horizon_api') THEN CREATE ROLE horizon_api LOGIN; END IF;
END $$;
SELECT format('ALTER ROLE horizon_api PASSWORD %L', :'api_pw') \gexec
GRANT anon TO horizon_api;
GRANT CONNECT ON DATABASE horizon TO horizon_api;
SQL
psql -f - < src/pipeline/schema.sql
echo "Schema applied: $(psql -At -c "select count(*) from information_schema.tables where table_schema like 'horizon\_%'") tables."
