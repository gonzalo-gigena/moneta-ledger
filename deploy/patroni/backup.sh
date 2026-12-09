#!/bin/sh
# Daily base backup of the current primary over the replication protocol (WAL-G remote backup:
# no access to the data directory needed), then keep the last $BACKUP_RETAIN_FULL full backups
# and the WAL they need. Point-in-time recovery spans that whole window.
# Env: PGHOST/PGPORT (the primary, e.g. HAProxy), PGUSER/PGPASSWORD (a REPLICATION user),
# WALG_S3_PREFIX and the AWS_* storage credentials.
# BACKUP_METRICS_FILE: where to write moneta_backup_last_success_timestamp_seconds after each
# success, for node_exporter's textfile collector (e.g. /textfile/moneta_backup.prom). The
# BackupStale alert fires when it is older than 26 h, or missing.
set -eu
: "${BACKUP_EVERY_SECONDS:=86400}" "${BACKUP_RETAIN_FULL:=7}" "${BACKUP_METRICS_FILE:=}"
while :; do
  if wal-g backup-push; then
    wal-g delete retain FULL "$BACKUP_RETAIN_FULL" --confirm
    echo "backup ok $(date -u +%FT%TZ)"
    if [ -n "$BACKUP_METRICS_FILE" ]; then   # write then rename: the collector never reads half a file
      echo "moneta_backup_last_success_timestamp_seconds $(date +%s)" > "$BACKUP_METRICS_FILE.tmp"
      mv "$BACKUP_METRICS_FILE.tmp" "$BACKUP_METRICS_FILE"
    fi
  else
    echo "BACKUP FAILED $(date -u +%FT%TZ)" >&2   # retried in 10 min
    sleep 600; continue
  fi
  sleep "$BACKUP_EVERY_SECONDS"
done
