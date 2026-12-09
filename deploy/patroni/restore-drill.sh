#!/bin/sh
# Restore drill (README runbook): restore the latest base backup plus every archived WAL segment
# into a scratch directory, start it, and print what it holds. Run it in a throwaway container
# with the same WALG_* / AWS_* env as the backup service; it never touches the live cluster.
# A real restore is the same steps pointed at the new data directory (with a recovery target).
set -eu
D=${RESTORE_DIR:-/tmp/restore}
rm -rf "$D"
wal-g backup-fetch "$D" LATEST
touch "$D/recovery.signal"
# Local socket access for the checks below (the restored pg_hba.conf has host lines only).
{ echo "local all all trust"; cat "$D/pg_hba.conf"; } > "$D/pg_hba.tmp" && mv "$D/pg_hba.tmp" "$D/pg_hba.conf"
cat >> "$D/postgresql.auto.conf" <<CONF
restore_command = 'wal-g wal-fetch %f %p'
archive_mode = off
synchronous_standby_names = ''
port = 5499
data_directory = '$D'
hba_file = '$D/pg_hba.conf'
ident_file = '$D/pg_ident.conf'
unix_socket_directories = '/tmp'
listen_addresses = ''
CONF
rm -f "$D/postmaster.pid"
chmod 700 "$D"
PG=/usr/lib/postgresql/17/bin
$PG/pg_ctl -D "$D" -l "$D/restore.log" -w -t 600 start
until [ "$($PG/psql -p 5499 -h /tmp -U postgres -Atc 'SELECT pg_is_in_recovery()' 2>/dev/null)" = f ]; do sleep 1; done
$PG/psql -p 5499 -h /tmp -U postgres -Atc \
  "SELECT 'restored: ' || count(*) || ' ledger rows, latest ' || coalesce(max(procesada_en)::text, 'none') FROM transactions"
$PG/pg_ctl -D "$D" -m fast stop
