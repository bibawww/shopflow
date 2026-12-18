#!/bin/bash
# Runs once on the primary at first start: creates a replication role and allows it in pg_hba.conf
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
  CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator_pass';
SQL
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
