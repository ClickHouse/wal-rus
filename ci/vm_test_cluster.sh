#!/bin/sh
# Start PostgreSQL with replication and trust authentication. Export PG*
# connection settings before running the command.
#
#   ci/vm_test_cluster.sh cargo test --features vm-test --locked
#
# tests/vm_live.rs connects over the unix socket (PGHOST), trust auth, no TLS.
# lib.sh's EXIT trap stops the cluster; we don't exec so the trap still fires.
set -eux

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
. "$SCRIPT_DIR/lib.sh"

pg_initdb
pg_replication_on
pg_hba_replication
# Tests compare restored files bytewise, hint bits alone never reach WAL
# without this or checksums (initdb default since PG18)
echo "wal_log_hints = on" >>"$PGDATA/postgresql.conf"
pg_start

# Already exported by lib.sh; restated since vm_live.rs reads them directly
export PGHOST PGPORT PGUSER PGDATABASE

"$@"
