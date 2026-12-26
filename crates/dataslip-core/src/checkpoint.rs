use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

use crate::error::DataslipError;
use crate::watermark::WatermarkValue;

pub const CHECKPOINT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobStatus {
    Running,
    Finalizing,
    Committed,
    Failed,
}

impl JobStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "Running",
            Self::Finalizing => "Finalizing",
            Self::Committed => "Committed",
            Self::Failed => "Failed",
        }
    }

    fn parse(s: &str) -> Result<Self, DataslipError> {
        match s {
            "Running" => Ok(Self::Running),
            "Finalizing" => Ok(Self::Finalizing),
            "Committed" => Ok(Self::Committed),
            "Failed" => Ok(Self::Failed),
            other => Err(DataslipError::CheckpointCorrupt(format!(
                "unknown job status '{other}'"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionState {
    Pending,
    InProgress,
    Succeeded,
    Failed,
}

impl PartitionState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::InProgress => "InProgress",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
        }
    }

    fn parse(s: &str) -> Result<Self, DataslipError> {
        match s {
            "Pending" => Ok(Self::Pending),
            "InProgress" => Ok(Self::InProgress),
            "Succeeded" => Ok(Self::Succeeded),
            "Failed" => Ok(Self::Failed),
            other => Err(DataslipError::CheckpointCorrupt(format!(
                "unknown partition state '{other}'"
            ))),
        }
    }
}

/// Durable job metadata. Intentionally holds no raw URIs, tokens, or passwords.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRecord {
    pub checkpoint_schema_version: u32,
    pub job_id: String,
    pub pipeline_name: String,
    pub source_table: String,
    pub target_table: String,
    pub mode: String,
    pub status: JobStatus,
    pub job_contract_hash: String,
    pub resolved_mapping_json: Option<String>,
    pub committed_watermark: Option<WatermarkValue>,
    pub upper_watermark: Option<WatermarkValue>,
    pub snapshot_epoch: Option<String>,
    pub active_staging_table: Option<String>,
    pub heartbeat_at_epoch_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRecord {
    pub job_id: String,
    pub partition_id: String,
    pub state: PartitionState,
    pub attempt_count: u32,
    pub rows_written: u64,
    pub last_error_code: Option<String>,
    pub updated_at_epoch_ms: i64,
}

#[async_trait]
pub trait CheckpointStore: Send + Sync {
    async fn create_or_load_job(&self, record: JobRecord) -> Result<JobRecord, DataslipError>;
    async fn load_job(&self, job_id: &str) -> Result<Option<JobRecord>, DataslipError>;
    async fn update_job_status(&self, job_id: &str, status: JobStatus)
        -> Result<(), DataslipError>;
    async fn upsert_partition(&self, record: PartitionRecord) -> Result<(), DataslipError>;
    async fn list_partitions(&self, job_id: &str) -> Result<Vec<PartitionRecord>, DataslipError>;
    async fn commit_watermark(
        &self,
        job_id: &str,
        watermark: WatermarkValue,
    ) -> Result<(), DataslipError>;
    async fn touch_heartbeat(&self, job_id: &str, epoch_ms: i64) -> Result<(), DataslipError>;
    async fn clear_active_staging_table(&self, job_id: &str) -> Result<(), DataslipError>;
    async fn find_stale_staging_tables(
        &self,
        stale_before_epoch_ms: i64,
    ) -> Result<Vec<(String, String)>, DataslipError>;
}

/// In-memory checkpoint store for unit tests and ephemeral runs.
#[derive(Default, Clone)]
pub struct InMemoryCheckpointStore {
    jobs: Arc<Mutex<HashMap<String, JobRecord>>>,
    partitions: Arc<Mutex<HashMap<(String, String), PartitionRecord>>>,
}

#[async_trait]
impl CheckpointStore for InMemoryCheckpointStore {
    async fn create_or_load_job(&self, record: JobRecord) -> Result<JobRecord, DataslipError> {
        let mut jobs = self.jobs.lock().expect("jobs mutex poisoned");
        if let Some(existing) = jobs.get(&record.job_id) {
            if existing.checkpoint_schema_version > CHECKPOINT_SCHEMA_VERSION {
                return Err(DataslipError::CheckpointCorrupt(format!(
                    "unsupported checkpoint_schema_version {}",
                    existing.checkpoint_schema_version
                )));
            }
            return Ok(existing.clone());
        }
        jobs.insert(record.job_id.clone(), record.clone());
        Ok(record)
    }

    async fn load_job(&self, job_id: &str) -> Result<Option<JobRecord>, DataslipError> {
        let jobs = self.jobs.lock().expect("jobs mutex poisoned");
        let rec = jobs.get(job_id).cloned();
        if let Some(ref r) = rec {
            if r.checkpoint_schema_version > CHECKPOINT_SCHEMA_VERSION {
                return Err(DataslipError::CheckpointCorrupt(format!(
                    "unsupported checkpoint_schema_version {}",
                    r.checkpoint_schema_version
                )));
            }
        }
        Ok(rec)
    }

    async fn update_job_status(
        &self,
        job_id: &str,
        status: JobStatus,
    ) -> Result<(), DataslipError> {
        let mut jobs = self.jobs.lock().expect("jobs mutex poisoned");
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| DataslipError::CheckpointCorrupt(format!("job '{job_id}' not found")))?;
        job.status = status;
        Ok(())
    }

    async fn upsert_partition(&self, record: PartitionRecord) -> Result<(), DataslipError> {
        let mut partitions = self.partitions.lock().expect("partitions mutex poisoned");
        partitions.insert((record.job_id.clone(), record.partition_id.clone()), record);
        Ok(())
    }

    async fn list_partitions(&self, job_id: &str) -> Result<Vec<PartitionRecord>, DataslipError> {
        let partitions = self.partitions.lock().expect("partitions mutex poisoned");
        let mut out: Vec<PartitionRecord> = partitions
            .values()
            .filter(|p| p.job_id == job_id)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.partition_id.cmp(&b.partition_id));
        Ok(out)
    }

    async fn commit_watermark(
        &self,
        job_id: &str,
        watermark: WatermarkValue,
    ) -> Result<(), DataslipError> {
        let mut jobs = self.jobs.lock().expect("jobs mutex poisoned");
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| DataslipError::CheckpointCorrupt(format!("job '{job_id}' not found")))?;
        job.committed_watermark = Some(watermark);
        job.status = JobStatus::Committed;
        job.active_staging_table = None;
        Ok(())
    }

    async fn touch_heartbeat(&self, job_id: &str, epoch_ms: i64) -> Result<(), DataslipError> {
        let mut jobs = self.jobs.lock().expect("jobs mutex poisoned");
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| DataslipError::CheckpointCorrupt(format!("job '{job_id}' not found")))?;
        job.heartbeat_at_epoch_ms = epoch_ms;
        Ok(())
    }

    async fn clear_active_staging_table(&self, job_id: &str) -> Result<(), DataslipError> {
        let mut jobs = self.jobs.lock().expect("jobs mutex poisoned");
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| DataslipError::CheckpointCorrupt(format!("job '{job_id}' not found")))?;
        job.active_staging_table = None;
        Ok(())
    }

    async fn find_stale_staging_tables(
        &self,
        stale_before_epoch_ms: i64,
    ) -> Result<Vec<(String, String)>, DataslipError> {
        let jobs = self.jobs.lock().expect("jobs mutex poisoned");
        let mut out = Vec::new();
        for job in jobs.values() {
            if job.heartbeat_at_epoch_ms < stale_before_epoch_ms {
                if let Some(ref tbl) = job.active_staging_table {
                    if tbl.starts_with("_dataslip_stage_") {
                        out.push((job.job_id.clone(), tbl.clone()));
                    }
                }
            }
        }
        out.sort();
        Ok(out)
    }
}

/// Durable SQLite WAL checkpoint store.
pub struct SqliteCheckpointStore {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteCheckpointStore {
    pub fn open(path: &Path) -> Result<Self, DataslipError> {
        let conn = Connection::open(path).map_err(|e| DataslipError::Io(e.to_string()))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA busy_timeout = 5000;
            CREATE TABLE IF NOT EXISTS dcs_jobs (
                job_id TEXT PRIMARY KEY,
                checkpoint_schema_version INTEGER NOT NULL,
                pipeline_name TEXT NOT NULL,
                source_table TEXT NOT NULL,
                target_table TEXT NOT NULL,
                mode TEXT NOT NULL,
                status TEXT NOT NULL,
                job_contract_hash TEXT NOT NULL,
                resolved_mapping_json TEXT,
                committed_watermark_json TEXT,
                upper_watermark_json TEXT,
                snapshot_epoch TEXT,
                active_staging_table TEXT,
                heartbeat_at_epoch_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dcs_partitions (
                job_id TEXT NOT NULL,
                partition_id TEXT NOT NULL,
                state TEXT NOT NULL,
                attempt_count INTEGER NOT NULL,
                rows_written INTEGER NOT NULL,
                last_error_code TEXT,
                updated_at_epoch_ms INTEGER NOT NULL,
                PRIMARY KEY (job_id, partition_id)
            );
            ",
        )
        .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn journal_mode(&self) -> Result<String, DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.query_row("PRAGMA journal_mode;", [], |row| row.get(0))
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))
    }

    fn row_to_job(row: &rusqlite::Row<'_>) -> Result<JobRecord, DataslipError> {
        let version: u32 = row
            .get(1)
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        if version > CHECKPOINT_SCHEMA_VERSION {
            return Err(DataslipError::CheckpointCorrupt(format!(
                "unsupported checkpoint_schema_version {version}"
            )));
        }
        let status_str: String = row
            .get(6)
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let committed_json: Option<String> = row
            .get(9)
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let upper_json: Option<String> = row
            .get(10)
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;

        let committed_watermark = match committed_json {
            Some(s) => Some(
                serde_json::from_str(&s)
                    .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            ),
            None => None,
        };
        let upper_watermark = match upper_json {
            Some(s) => Some(
                serde_json::from_str(&s)
                    .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            ),
            None => None,
        };

        Ok(JobRecord {
            job_id: row
                .get(0)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            checkpoint_schema_version: version,
            pipeline_name: row
                .get(2)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            source_table: row
                .get(3)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            target_table: row
                .get(4)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            mode: row
                .get(5)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            status: JobStatus::parse(&status_str)?,
            job_contract_hash: row
                .get(7)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            resolved_mapping_json: row
                .get(8)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            committed_watermark,
            upper_watermark,
            snapshot_epoch: row
                .get(11)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            active_staging_table: row
                .get(12)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
            heartbeat_at_epoch_ms: row
                .get(13)
                .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?,
        })
    }
}

#[async_trait]
impl CheckpointStore for SqliteCheckpointStore {
    async fn create_or_load_job(&self, record: JobRecord) -> Result<JobRecord, DataslipError> {
        if let Some(existing) = self.load_job(&record.job_id).await? {
            return Ok(existing);
        }
        let committed_json = record
            .committed_watermark
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let upper_json = record
            .upper_watermark
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;

        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            "INSERT INTO dcs_jobs (
                job_id, checkpoint_schema_version, pipeline_name, source_table, target_table,
                mode, status, job_contract_hash, resolved_mapping_json,
                committed_watermark_json, upper_watermark_json, snapshot_epoch,
                active_staging_table, heartbeat_at_epoch_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                record.job_id,
                record.checkpoint_schema_version,
                record.pipeline_name,
                record.source_table,
                record.target_table,
                record.mode,
                record.status.as_str(),
                record.job_contract_hash,
                record.resolved_mapping_json,
                committed_json,
                upper_json,
                record.snapshot_epoch,
                record.active_staging_table,
                record.heartbeat_at_epoch_ms,
            ],
        )
        .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        Ok(record)
    }

    async fn load_job(&self, job_id: &str) -> Result<Option<JobRecord>, DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn
            .prepare(
                "SELECT job_id, checkpoint_schema_version, pipeline_name, source_table, target_table,
                        mode, status, job_contract_hash, resolved_mapping_json,
                        committed_watermark_json, upper_watermark_json, snapshot_epoch,
                        active_staging_table, heartbeat_at_epoch_ms
                 FROM dcs_jobs WHERE job_id = ?1",
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let mut rows = stmt
            .query(params![job_id])
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        if let Some(row) = rows
            .next()
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?
        {
            Ok(Some(Self::row_to_job(row)?))
        } else {
            Ok(None)
        }
    }

    async fn update_job_status(
        &self,
        job_id: &str,
        status: JobStatus,
    ) -> Result<(), DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let changed = conn
            .execute(
                "UPDATE dcs_jobs SET status = ?1 WHERE job_id = ?2",
                params![status.as_str(), job_id],
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        if changed == 0 {
            return Err(DataslipError::CheckpointCorrupt(format!(
                "job '{job_id}' not found"
            )));
        }
        Ok(())
    }

    async fn upsert_partition(&self, record: PartitionRecord) -> Result<(), DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        conn.execute(
            "INSERT INTO dcs_partitions (
                job_id, partition_id, state, attempt_count, rows_written,
                last_error_code, updated_at_epoch_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(job_id, partition_id) DO UPDATE SET
                state = excluded.state,
                attempt_count = excluded.attempt_count,
                rows_written = excluded.rows_written,
                last_error_code = excluded.last_error_code,
                updated_at_epoch_ms = excluded.updated_at_epoch_ms",
            params![
                record.job_id,
                record.partition_id,
                record.state.as_str(),
                record.attempt_count,
                record.rows_written,
                record.last_error_code,
                record.updated_at_epoch_ms,
            ],
        )
        .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        Ok(())
    }

    async fn list_partitions(&self, job_id: &str) -> Result<Vec<PartitionRecord>, DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn
            .prepare(
                "SELECT job_id, partition_id, state, attempt_count, rows_written,
                        last_error_code, updated_at_epoch_ms
                 FROM dcs_partitions WHERE job_id = ?1 ORDER BY partition_id",
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let mapped = stmt
            .query_map(params![job_id], |row| {
                let state_str: String = row.get(2)?;
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    state_str,
                    row.get::<_, u32>(3)?,
                    row.get::<_, u64>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            })
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;

        let mut out = Vec::new();
        for item in mapped {
            let (jid, pid, state_str, attempts, rows_written, err_code, updated_at) =
                item.map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
            out.push(PartitionRecord {
                job_id: jid,
                partition_id: pid,
                state: PartitionState::parse(&state_str)?,
                attempt_count: attempts,
                rows_written,
                last_error_code: err_code,
                updated_at_epoch_ms: updated_at,
            });
        }
        Ok(out)
    }

    async fn commit_watermark(
        &self,
        job_id: &str,
        watermark: WatermarkValue,
    ) -> Result<(), DataslipError> {
        let wm_json = serde_json::to_string(&watermark)
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let changed = conn
            .execute(
                "UPDATE dcs_jobs
                 SET committed_watermark_json = ?1, status = ?2, active_staging_table = NULL
                 WHERE job_id = ?3",
                params![wm_json, JobStatus::Committed.as_str(), job_id],
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        if changed == 0 {
            return Err(DataslipError::CheckpointCorrupt(format!(
                "job '{job_id}' not found"
            )));
        }
        Ok(())
    }

    async fn touch_heartbeat(&self, job_id: &str, epoch_ms: i64) -> Result<(), DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let changed = conn
            .execute(
                "UPDATE dcs_jobs SET heartbeat_at_epoch_ms = ?1 WHERE job_id = ?2",
                params![epoch_ms, job_id],
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        if changed == 0 {
            return Err(DataslipError::CheckpointCorrupt(format!(
                "job '{job_id}' not found"
            )));
        }
        Ok(())
    }

    async fn clear_active_staging_table(&self, job_id: &str) -> Result<(), DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let changed = conn
            .execute(
                "UPDATE dcs_jobs SET active_staging_table = NULL WHERE job_id = ?1",
                params![job_id],
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        if changed == 0 {
            return Err(DataslipError::CheckpointCorrupt(format!(
                "job '{job_id}' not found"
            )));
        }
        Ok(())
    }

    async fn find_stale_staging_tables(
        &self,
        stale_before_epoch_ms: i64,
    ) -> Result<Vec<(String, String)>, DataslipError> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn
            .prepare(
                "SELECT job_id, active_staging_table FROM dcs_jobs
                 WHERE heartbeat_at_epoch_ms < ?1
                   AND active_staging_table IS NOT NULL
                   AND substr(active_staging_table, 1, 16) = '_dataslip_stage_'
                 ORDER BY job_id",
            )
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let rows = stmt
            .query_map(params![stale_before_epoch_ms], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| DataslipError::CheckpointCorrupt(e.to_string()))?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watermark::WatermarkScalar;
    use tempfile::NamedTempFile;

    fn sample_job(id: &str, heartbeat_ms: i64, staging: Option<&str>) -> JobRecord {
        JobRecord {
            checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION,
            job_id: id.into(),
            pipeline_name: "orders_sync".into(),
            source_table: "public.orders".into(),
            target_table: "analytics.orders".into(),
            mode: "incremental".into(),
            status: JobStatus::Running,
            job_contract_hash: "abc123".into(),
            resolved_mapping_json: Some(r#"{"ord_id":"order_id"}"#.into()),
            committed_watermark: None,
            upper_watermark: Some(WatermarkValue {
                values: vec![WatermarkScalar::Int(500)],
            }),
            snapshot_epoch: Some("snap-1".into()),
            active_staging_table: staging.map(str::to_string),
            heartbeat_at_epoch_ms: heartbeat_ms,
        }
    }

    #[tokio::test]
    async fn test_sqlite_wal_roundtrip_and_partition_resume() {
        let tmp = NamedTempFile::new().expect("temp file");
        let path = tmp.path().to_path_buf();

        let store = SqliteCheckpointStore::open(&path).expect("open sqlite");
        assert_eq!(store.journal_mode().expect("journal mode"), "wal");

        let job = sample_job("job_1", 1000, Some("_dataslip_stage_job_1"));
        store.create_or_load_job(job.clone()).await.expect("create");
        store
            .upsert_partition(PartitionRecord {
                job_id: "job_1".into(),
                partition_id: "p0".into(),
                state: PartitionState::Succeeded,
                attempt_count: 1,
                rows_written: 1000,
                last_error_code: None,
                updated_at_epoch_ms: 1001,
            })
            .await
            .expect("upsert p0");
        store
            .upsert_partition(PartitionRecord {
                job_id: "job_1".into(),
                partition_id: "p1".into(),
                state: PartitionState::InProgress,
                attempt_count: 1,
                rows_written: 250,
                last_error_code: None,
                updated_at_epoch_ms: 1002,
            })
            .await
            .expect("upsert p1");
        drop(store);

        let reopened = SqliteCheckpointStore::open(&path).expect("reopen sqlite");
        let loaded = reopened
            .load_job("job_1")
            .await
            .expect("load")
            .expect("exists");
        assert_eq!(loaded, job);
        let parts = reopened.list_partitions("job_1").await.expect("list");
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].state, PartitionState::Succeeded);
        assert_eq!(parts[1].state, PartitionState::InProgress);
    }

    #[tokio::test]
    async fn test_commit_watermark_clears_staging_and_sets_committed() {
        let store = InMemoryCheckpointStore::default();
        store
            .create_or_load_job(sample_job("job_2", 1000, Some("_dataslip_stage_job_2")))
            .await
            .expect("create");
        store
            .update_job_status("job_2", JobStatus::Finalizing)
            .await
            .expect("finalizing");
        let wm = WatermarkValue {
            values: vec![WatermarkScalar::Int(500)],
        };
        store
            .commit_watermark("job_2", wm.clone())
            .await
            .expect("commit");
        let loaded = store.load_job("job_2").await.expect("load").expect("job");
        assert_eq!(loaded.status, JobStatus::Committed);
        assert_eq!(loaded.committed_watermark, Some(wm));
        assert_eq!(loaded.active_staging_table, None);
    }

    #[tokio::test]
    async fn test_find_stale_staging_tables_skips_active_jobs() {
        let tmp = NamedTempFile::new().expect("temp file");
        let store = SqliteCheckpointStore::open(tmp.path()).expect("open sqlite");
        store
            .create_or_load_job(sample_job(
                "stale_job",
                100,
                Some("_dataslip_stage_stale_job"),
            ))
            .await
            .expect("stale");
        store
            .create_or_load_job(sample_job(
                "live_job",
                900,
                Some("_dataslip_stage_live_job"),
            ))
            .await
            .expect("live");

        let stale = store
            .find_stale_staging_tables(500)
            .await
            .expect("find stale");
        assert_eq!(
            stale,
            vec![("stale_job".into(), "_dataslip_stage_stale_job".into())]
        );
    }

    #[tokio::test]
    async fn test_checkpoint_json_contains_no_secret_fields() {
        let json = serde_json::to_string(&sample_job("job_3", 100, None)).expect("serialize");
        let lower = json.to_lowercase();
        assert!(!lower.contains("password"));
        assert!(!lower.contains("token"));
        assert!(!lower.contains("uri"));
    }

    #[tokio::test]
    async fn test_rejects_unsupported_future_checkpoint_version() {
        let tmp = NamedTempFile::new().expect("temp file");
        let store = SqliteCheckpointStore::open(tmp.path()).expect("open sqlite");
        let mut future = sample_job("future_job", 100, None);
        future.checkpoint_schema_version = 999;
        store
            .create_or_load_job(future)
            .await
            .expect("insert future row");
        let err = store
            .load_job("future_job")
            .await
            .expect_err("must reject future version");
        assert!(matches!(err, DataslipError::CheckpointCorrupt(_)));
    }
}
