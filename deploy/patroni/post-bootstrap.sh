#!/bin/sh
# Patroni post_bootstrap (runs once, on the node that initializes the cluster; $1 = superuser URL).
# The backup job logs in as `replicator`, and WAL-G also reads server settings. Patroni creates
# that user only after this hook (then sets its password/REPLICATION), so create it here if needed.
set -eu
psql "$1" -v ON_ERROR_STOP=1 <<'SQL'
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE ROLE replicator LOGIN REPLICATION;
  END IF;
END $$;
GRANT pg_read_all_settings, pg_monitor TO replicator;
SQL
