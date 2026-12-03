#!/bin/sh
set -eu
# Apply each file and its version marker in the same transaction. The mounted
# migrations directory is shared by the standalone database and shard clusters.
psql -X -v ON_ERROR_STOP=1 -c 'BEGIN; SELECT pg_advisory_xact_lock(24062026); CREATE TABLE IF NOT EXISTS wallet_schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()); COMMIT'
for file in /migrations/*.up.sql; do
    name=${file##*/}
    if [ "${SKIP_TEST_SEED:-0}" = "1" ] && [ "$name" = "004_seed_test_data.up.sql" ]; then
        continue
    fi
    {
        echo 'BEGIN;'
        echo "SELECT pg_advisory_xact_lock(24062026);"
        echo "SELECT NOT EXISTS (SELECT FROM wallet_schema_migrations WHERE name = :'name') AS pending \\gset"
        echo '\if :pending'
        cat "$file"
        echo
        echo "INSERT INTO wallet_schema_migrations(name) VALUES (:'name');"
        echo '\endif'
        echo 'COMMIT;'
    } | psql -X -v ON_ERROR_STOP=1 -v name="$name"
done
