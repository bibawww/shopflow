#!/bin/bash
# Bootstraps a hot-standby replica from the primary (physical streaming replication).
# pg_basebackup copies the primary's data directory; -R writes standby.signal and
# primary_conninfo so that on start the server streams WAL from the primary.
set -e
PGDATA=/var/lib/postgresql/data

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[replica] waiting for primary..."
  until pg_isready -h postgres-primary -p 5432 -U shopflow; do sleep 1; done
  echo "[replica] taking base backup from primary"
  rm -rf "${PGDATA:?}"/*
  pg_basebackup -h postgres-primary -p 5432 -U replicator -D "$PGDATA" -Fp -Xs -P -R
  chmod 700 "$PGDATA"
fi

echo "[replica] starting as hot standby (read-only)"
exec postgres -c hot_standby=on
