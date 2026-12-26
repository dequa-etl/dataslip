# Operations & Deployment Runbook (`dataslip` / `dataslip`)

This runbook covers the operational practices required to deploy `dataslip` safely in production.

---

## 1. Checkpoint Database Storage (SQLite WAL)

`dataslip` stores job state, partition progress, and committed watermarks in a SQLite database configured with `WAL` journal mode and `busy_timeout = 5000`.

- **Use a dedicated local/POSIX persistent volume** (e.g., Kubernetes `ReadWriteOnce` block volume, EBS gp3, local NVMe).
- **Do NOT place the checkpoint DB on NFS/SMB/EFS**—POSIX byte-range locking required by SQLite WAL is unreliable on network filesystems.
- **One writer per job ID:** Avoid running two concurrent `dataslip transfer --resume <job_id>` processes against the same checkpoint file.

---

## 2. Checkpoint Backup & Retention

- Back up the checkpoint DB online while idle (or via SQLite's safe online backup):
  ```bash
  sqlite3 /data/dataslip_state.db ".backup '/backups/dcs_state-$(date +%F).db'"
  ```
- Retain daily backups according to your RPO/replay window (e.g., 14–30 days).
- Clean up stale staging tables periodically:
  ```bash
  # Dry run first
  dataslip cleanup --checkpoint /data/dataslip_state.db --stale-after-ms 86400000

  # Apply drops once verified (strictly guarded to `_dataslip_stage_` prefix)
  dataslip cleanup --checkpoint /data/dataslip_state.db --stale-after-ms 86400000 --apply --target-path /data/target.db
  ```

---

## 3. Memory Sizing (`--max-arrow-memory-mb`)

Always pass `--max-arrow-memory-mb` explicitly, sized below the container memory limit to leave headroom for OS buffers, TLS/driver buffers, and SQLite/Parquet compression buffers:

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
- Alert on non-zero exit codes:

| Exit Code | Meaning |
|---:|---|
| `0` | Success (or `dataslip compare` without `--fail-on-drift`) |
| `1` | Data drift detected by `dataslip compare --fail-on-drift` (or runtime/IO error) |
| `2` | Configuration / CLI / schema-mismatch error (non-retryable) |
| `3+` | Transient network / retryable or internal error (see `DataslipError::exit_code()`) |

- **Secrets:** Always supply credentials via environment variables (`uri_env`) or your orchestrator's secret injection—never commit passwords or tokens in YAML files.

---

## 5. Version Pinning & Rollback

- **Docker image:** Pin immutable tags or digests in production manifests (avoid `:latest`):
  ```bash
  docker run --rm ghcr.io/<OWNER>/dataslip:0.1.0@sha256:<DIGEST> transfer --config /data/job.yaml
  ```
- **Python wheel:** Pin exact wheel version (`dataslip==0.1.0`) in `requirements.txt` / `pyproject.toml`.
- **Rollback procedure:**
  1. Halt scheduled triggers for the affected pipeline.
  2. Roll the image tag / wheel version back to the last known-good version.
  3. Inspect checkpoint state via `dataslip status --checkpoint <db> --job <job_id>` before resuming.
  4. Never downgrade across incompatible `checkpoint_schema_version` values (current version: `1`).
