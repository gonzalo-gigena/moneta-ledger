#!/bin/sh
# Daily base backup of the current primary over the replication protocol (WAL-G remote backup:
# no access to the data directory needed), then keep the last $BACKUP_RETAIN_FULL full backups
# and the WAL they need. Point-in-time recovery spans that whole window.
# Env: PGHOST/PGPORT (the primary, e.g. HAProxy), PGUSER/PGPASSWORD (a REPLICATION user),
# WALG_S3_PREFIX and the AWS_* storage credentials.
set -eu
: "${BACKUP_EVERY_SECONDS:=86400}" "${BACKUP_RETAIN_FULL:=7}"
while :; do
  if wal-g backup-push; then
    wal-g delete retain FULL "$BACKUP_RETAIN_FULL" --confirm
    echo "backup ok $(date -u +%FT%TZ)"
  else
    echo "BACKUP FAILED $(date -u +%FT%TZ)" >&2   # retried in 10 min
    sleep 600; continue
  fi
  sleep "$BACKUP_EVERY_SECONDS"
done
