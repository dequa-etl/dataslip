# Operations & Deployment Runbook (`dataslip`)

This runbook covers the operational practices required to deploy `dataslip` safely in production.

> **Scope note:** The templates and scripts under [`deploy/`](../deploy/) satisfy **repo-side operational readiness**. They do **not** verify a live production deployment—you must still provision volumes, secrets, scheduled backups, log forwarding, and alerting in your target environment.

---

## 1. Checkpoint Database Storage (SQLite WAL)

`dataslip` stores job state, partition progress, and committed watermarks in a SQLite database configured with `WAL` journal mode and `busy_timeout = 5000`.

- **Use a dedicated local/POSIX persistent volume** (e.g., Kubernetes `ReadWriteOnce` block volume, EBS gp3, local NVMe).
- **Do NOT place the checkpoint DB on NFS/SMB/EFS**—POSIX byte-range locking required by SQLite WAL is unreliable on network filesystems.
- **Non-root ownership:** The container image runs as `uid=10001` / `gid=10001` (`dataslip:dataslip`) with `WORKDIR /data`. Ensure the mounted volume is writable by `10001:10001`.
- **One writer per job ID:** Avoid running two concurrent `dataslip transfer --resume <job_id>` processes against the same checkpoint file.
- **Reference manifest:** [`deploy/docker-compose.prod.yml`](../deploy/docker-compose.prod.yml) mounts a named `local` volume (`dataslip_state`) at `/data` with a read-only root filesystem.

---

## 2. Checkpoint Backup & Retention

Use the ready-to-run backup script [`deploy/backup-checkpoint.sh`](../deploy/backup-checkpoint.sh) (cron or Kubernetes `CronJob`), which performs a WAL-safe online backup via SQLite's `.backup` API, runs `PRAGMA integrity_check;`, and enforces retention:

```bash
CHECKPOINT_DB=/data/dataslip_state.db \
BACKUP_DIR=/backups \
RETENTION_DAYS=30 \
./deploy/backup-checkpoint.sh
```

Or run the equivalent manual command while idle:

```bash
sqlite3 /data/dataslip_state.db ".timeout 5000" ".backup '/backups/dataslip_state-$(date -u +%Y%m%dT%H%M%SZ).db'"
```

- **Retention policy:** Retain daily backups for **14–30 days** (at minimum covering your RPO / incremental replay window). Test periodic restores to a scratch path and confirm `dataslip status --checkpoint <restored.db> --job <job_id>` succeeds.
- **Stale staging cleanup:** Run periodically (dry-run first):
  ```bash
  # Dry run first
  dataslip cleanup --checkpoint /data/dataslip_state.db --stale-after-ms 86400000

  # Apply drops once verified (strictly guarded to `_dataslip_stage_` prefix)
  dataslip cleanup --checkpoint /data/dataslip_state.db --stale-after-ms 86400000 --apply --target-path /data/target.db
  ```

---

## 3. Memory Sizing (`--max-arrow-memory-mb`)

Always pass `--max-arrow-memory-mb` explicitly, sized below the container memory limit to leave headroom for OS buffers, TLS/driver buffers, and SQLite/Parquet compression buffers (see [`deploy/docker-compose.prod.yml`](../deploy/docker-compose.prod.yml)):

| Container Memory Limit | Recommended `--max-arrow-memory-mb` |
|---:|---:|
| `1 GiB` | `512` |
| `2 GiB` | `1024` |
| `4 GiB` | `2048` |
| `8 GiB` | `4096` |

> Tip: For wide Parquet files (100+ columns), start at `50%` of container memory and tune upward based on observed RSS.

---

## 4. Logging, Exit Codes & Alerting

- `dataslip` writes structured JSON reports to `stdout` and human-readable errors to `stderr`.
- Route both streams to your log aggregator (CloudWatch, Datadog, Loki, Splunk).
- See [`deploy/alerts.md`](../deploy/alerts.md) for Prometheus/Alertmanager, Loki/LogQL, and CloudWatch metric-filter templates.
- Alert on non-zero exit codes (matches `DataslipError::exit_code()` in [`crates/dataslip-core/src/error.rs`](../crates/dataslip-core/src/error.rs)):

| Exit Code | Meaning |
|---:|---|
| `0` | Success (or `dataslip compare` without `--fail-on-drift`) |
| `1` | Runtime / IO / checkpoint error, or data drift detected by `dataslip compare --fail-on-drift` |
| `2` | `ConfigInvalid`, `SchemaMismatch`, or `CapabilityUnsupported` (non-retryable) |
| `3` | `AuthFailed` (non-retryable until credentials/RBAC are fixed) |
| `137` | Container terminated by OOMKiller (`SIGKILL`) |

- **Secrets:** Always supply credentials via environment variables (`uri_env`) or your orchestrator's secret injection—never commit passwords or tokens in YAML files.

---

## 5. Version Pinning & Rollback

### Version Pinning
- **Docker image:** Pin immutable release tags or `@sha256` digests in production manifests (never `:latest`):
  ```bash
  DATASLIP_IMAGE=ghcr.io/<OWNER>/dataslip:0.1.0@sha256:<DIGEST> \
    docker compose -f deploy/docker-compose.prod.yml up --abort-on-container-exit
  ```
- **Python wheel:** Pin exact wheel version in `requirements.txt` / `pyproject.toml` (current version in `crates/dataslip-python/pyproject.toml`: `0.1.0`):
  ```text
  dataslip==0.1.0
  ```

### Rollback Procedure

#### Container Image Rollback
1. Halt scheduled triggers for the affected pipeline so no concurrent writer touches the checkpoint DB.
2. Take a safety backup of the checkpoint DB via [`deploy/backup-checkpoint.sh`](../deploy/backup-checkpoint.sh).
3. Update `DATASLIP_IMAGE` (or your Kubernetes/orchestrator manifest) back to the last known-good immutable tag/digest.
4. Inspect checkpoint state before resuming:
   ```bash
   dataslip status --checkpoint /data/dataslip_state.db --job <job_id>
   ```
5. Verify `checkpoint_schema_version` compatibility — **never downgrade across incompatible `checkpoint_schema_version` values** (current version: `1`, defined in `CHECKPOINT_SCHEMA_VERSION` in [`crates/dataslip-core/src/checkpoint.rs`](../crates/dataslip-core/src/checkpoint.rs)).
6. Run a single smoke/resume invocation and confirm exit code `0`, then re-enable scheduled triggers.

#### Python Wheel Rollback
1. Halt the Python job / orchestrator DAG using `dataslip`.
2. Reinstall the previous pinned wheel version:
   ```bash
   pip install --force-reinstall --no-deps dataslip==<PREVIOUS_VERSION>
   ```
   (Or restore the exact archived `.whl` artifact from your internal package registry / build cache.)
3. Verify the installed version:
   ```bash
   python -c "import dataslip, importlib.metadata; print(importlib.metadata.version('dataslip'))"
   ```
4. Re-run the smoke check against a non-production SQLite copy (or `compare_sqlite_tables`) before re-enabling scheduled triggers.
