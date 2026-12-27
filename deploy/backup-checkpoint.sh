#!/usr/bin/env bash
# Safe online backup and retention script for the dataslip SQLite WAL checkpoint DB.
#
# Usage:
#   CHECKPOINT_DB=/data/dataslip_state.db \
#   BACKUP_DIR=/backups \
#   RETENTION_DAYS=30 \
#   ./deploy/backup-checkpoint.sh
#
# Requirements:
#   - `sqlite3` CLI installed on the host/sidecar with local POSIX access to CHECKPOINT_DB.
#   - Run from a host or sidecar mounting the same local volume as `/data` (not NFS/SMB/EFS).
#   - Safe to schedule via cron or Kubernetes CronJob.

set -euo pipefail

CHECKPOINT_DB="${CHECKPOINT_DB:-/data/dataslip_state.db}"
BACKUP_DIR="${BACKUP_DIR:-/backups}"
RETENTION_DAYS="${RETENTION_DAYS:-30}"
VERIFY_INTEGRITY="${VERIFY_INTEGRITY:-1}"
RUN_CLEANUP_DRY_RUN="${RUN_CLEANUP_DRY_RUN:-0}"
STALE_AFTER_MS="${STALE_AFTER_MS:-86400000}"

if ! command -v sqlite3 >/dev/null 2>&1; then
  echo "ERROR: sqlite3 CLI is required for safe online WAL backups" >&2
  exit 2
fi

if [[ ! -f "${CHECKPOINT_DB}" ]]; then
  echo "ERROR: checkpoint DB not found at ${CHECKPOINT_DB}" >&2
  exit 2
fi

if ! [[ "${RETENTION_DAYS}" =~ ^[0-9]+$ ]]; then
  echo "ERROR: RETENTION_DAYS must be a non-negative integer, got '${RETENTION_DAYS}'" >&2
  exit 2
fi

mkdir -p "${BACKUP_DIR}"

TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
TARGET_FILE="${BACKUP_DIR}/dataslip_state-${TIMESTAMP}.db"
TMP_FILE="${TARGET_FILE}.tmp"

cleanup_tmp() {
  rm -f "${TMP_FILE}"
}
trap cleanup_tmp EXIT

echo "INFO: starting online backup ${CHECKPOINT_DB} -> ${TARGET_FILE}"
sqlite3 "${CHECKPOINT_DB}" ".timeout 5000" ".backup '${TMP_FILE}'"

if [[ "${VERIFY_INTEGRITY}" == "1" ]]; then
  INTEGRITY="$(sqlite3 "${TMP_FILE}" "PRAGMA integrity_check;")"
  if [[ "${INTEGRITY}" != "ok" ]]; then
    echo "ERROR: backup integrity check failed: ${INTEGRITY}" >&2
    exit 1
  fi
  echo "INFO: backup integrity_check passed"
fi

mv -f "${TMP_FILE}" "${TARGET_FILE}"
echo "INFO: backup committed: ${TARGET_FILE}"

# Retention policy: delete backups older than RETENTION_DAYS days.
DELETED_COUNT="$(find "${BACKUP_DIR}" -maxdepth 1 -type f -name 'dataslip_state-*.db' -mtime "+${RETENTION_DAYS}" -print -delete | wc -l | tr -d ' ')"
echo "INFO: retention complete (days=${RETENTION_DAYS}, deleted=${DELETED_COUNT})"

# Optional dry-run check for stale `_dataslip_stage_*` tables.
if [[ "${RUN_CLEANUP_DRY_RUN}" == "1" ]]; then
  if command -v dataslip >/dev/null 2>&1; then
    echo "INFO: running dataslip cleanup dry-run (stale_after_ms=${STALE_AFTER_MS})"
    dataslip cleanup --checkpoint "${CHECKPOINT_DB}" --stale-after-ms "${STALE_AFTER_MS}"
  else
    echo "WARN: dataslip binary not found; skipping cleanup dry-run" >&2
  fi
fi
