use std::pin::Pin;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::error::DataslipError;
use crate::memory::MemoryReservationHandle;
use crate::schema::{CanonicalSchema, SchemaEvolutionPolicy};
use crate::watermark::{WatermarkColumn, WatermarkValue};

pub type RecordBatchStream = Pin<Box<dyn Stream<Item = Result<RecordBatch, DataslipError>> + Send>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteMode {
    Append,
    Upsert,
    Merge,
    TruncateLoad,
    StagingSwap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionLevel {
    None,
    PerChunk,
    MultiStatement,
    AtomicTableSwap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryGuarantee {
    AtLeastOnce,
    IdempotentAtLeastOnce,
    AtomicReplace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotConsistency {
    Required,
    BestEffort,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilterOp {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
    In,
    IsNull,
    IsNotNull,
}

/// Structured bound-parameter predicate (never raw SQL).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FilterPredicate {
    pub column: String,
    pub op: FilterOp,
    pub value: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorCapabilities {
    pub bulk_read: bool,
    pub bulk_write: bool,
    pub streaming_read: bool,
    pub arrow_native_wire: bool,
    pub durable_time_travel: bool,
    pub persistent_staging: bool,
    pub transactions: TransactionLevel,
    pub supported_write_modes: Vec<WriteMode>,
    pub supported_schema_policies: Vec<SchemaEvolutionPolicy>,
    pub range_partitioning: bool,
    pub row_count_verification: bool,
    pub max_recommended_parallelism: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRef {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotHandle {
    pub epoch: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PartitionBounds {
    FullScan,
    Range {
        column: String,
        lower_inclusive: Option<serde_json::Value>,
        upper_exclusive: Option<serde_json::Value>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub id: String,
    pub bounds: PartitionBounds,
    pub estimated_rows: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ReadPlanRequest {
    pub table: TableRef,
    pub columns: Vec<String>,
    pub filters: Vec<FilterPredicate>,
    pub desired_partitions: u16,
}

#[derive(Debug, Clone)]
pub struct ReadPartitionRequest {
    pub table: TableRef,
    pub columns: Vec<String>,
    pub filters: Vec<FilterPredicate>,
    pub partition: PartitionSpec,
    pub batch_target_rows: usize,
    pub batch_target_bytes: usize,
    pub row_limit: Option<u64>,
    /// Number of rows to skip before returning results (for chunked reads).
    /// Defaults to 0. Combined with `row_limit`, enables offset-based pagination.
    pub offset: u64,
}

#[derive(Debug, Clone)]
pub struct PrepareTargetRequest {
    pub table: TableRef,
    pub schema: CanonicalSchema,
    pub write_mode: WriteMode,
    pub primary_key: Vec<String>,
    pub create_if_missing: bool,
    pub allow_partial_ddl: bool,
    pub staging_table_name: Option<String>,
    pub is_resume: bool,
}

#[derive(Debug, Clone)]
pub struct TargetContext {
    pub table: TableRef,
    pub staging_table_name: Option<String>,
    pub write_mode: WriteMode,
    pub primary_key: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobOutcome {
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WriteStats {
    pub rows_written: u64,
    pub bytes_written: u64,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferReport {
    pub job_id: String,
    pub status: JobOutcome,
    pub delivery_guarantee: DeliveryGuarantee,
    pub snapshot_consistency_used: SnapshotConsistency,
    pub mixed_epoch_warning: bool,
    pub rows_read: u64,
    pub rows_written: u64,
    pub bytes_transferred: u64,
    pub peak_arrow_memory_bytes: usize,
    pub duration_ms: u64,
    pub partitions_succeeded: u64,
    pub partitions_failed: u64,
    pub committed_watermark: Option<WatermarkValue>,
}

/// Maps `(WriteMode, TransactionLevel)` to the truthful `DeliveryGuarantee`.
pub fn resolve_delivery_guarantee(mode: WriteMode, tx: TransactionLevel) -> DeliveryGuarantee {
    match (mode, tx) {
        (WriteMode::StagingSwap, TransactionLevel::AtomicTableSwap) => {
            DeliveryGuarantee::AtomicReplace
        }
        (WriteMode::TruncateLoad, TransactionLevel::MultiStatement) => {
            DeliveryGuarantee::AtomicReplace
        }
        (WriteMode::TruncateLoad, _) => DeliveryGuarantee::AtLeastOnce,
        (WriteMode::Upsert | WriteMode::Merge, _) => DeliveryGuarantee::IdempotentAtLeastOnce,
        (WriteMode::Append, _) => DeliveryGuarantee::AtLeastOnce,
        (WriteMode::StagingSwap, _) => DeliveryGuarantee::AtLeastOnce,
    }
}

pub trait DialectQuoter: Send + Sync {
    fn quote_ident(&self, ident: &str) -> String;
    fn placeholder(&self, index: usize) -> String;
}

#[async_trait]
pub trait Connector: Send + Sync {
    fn id(&self) -> &str;
    fn quoter(&self) -> &dyn DialectQuoter;
    fn capabilities(&self) -> &ConnectorCapabilities;
    async fn health_check(&self) -> Result<(), DataslipError>;
    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError>;
    async fn close(&self) -> Result<(), DataslipError>;
}

#[async_trait]
pub trait SourceConnector: Connector {
    async fn begin_snapshot(
        &self,
        _table: &TableRef,
    ) -> Result<Option<SnapshotHandle>, DataslipError> {
        Ok(None)
    }

    async fn end_snapshot(&self, _snapshot: SnapshotHandle) -> Result<(), DataslipError> {
        Ok(())
    }

    async fn plan_partitions(
        &self,
        req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError>;

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        snapshot: Option<&SnapshotHandle>,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError>;

    async fn fetch_max_watermark(
        &self,
        table: &TableRef,
        columns: &[WatermarkColumn],
        filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError>;
}

#[async_trait]
pub trait SinkConnector: Connector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError>;

    async fn write_partition(
        &self,
        ctx: &TargetContext,
        partition: &PartitionSpec,
        stream: RecordBatchStream,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<WriteStats, DataslipError>;

    async fn finalize_target(
        &self,
        ctx: &TargetContext,
        outcome: JobOutcome,
    ) -> Result<(), DataslipError>;

    /// Whether this sink writes untyped text/JSON files (e.g. CSV, NDJSON) where
    /// `describe_table` reports inferred `Utf8` rather than a rigid persisted schema.
    /// When `true`, `TruncateLoad` skips target schema validation and `Append`
    /// validates column names without rejecting `source -> Utf8` conversions.
    fn is_untyped_file_sink(&self) -> bool {
        false
    }

    /// Whether `TruncateLoad` completely replaces the target file/schema (e.g.
    /// Parquet, CSV, NDJSON) rather than truncating rows inside a fixed DB table.
    fn replaces_schema_on_truncate(&self) -> bool {
        self.is_untyped_file_sink()
    }

    /// Whether `source` can be written losslessly into an existing target column
    /// of type `target` (e.g. `Float32 -> Float64` or `Int32 -> Int64` on SQLite).
    fn types_compatible(
        &self,
        source: &crate::schema::CanonicalType,
        target: &crate::schema::CanonicalType,
    ) -> bool {
        source == target
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_delivery_guarantee_mapping_matches_spec() {
        assert_eq!(
            resolve_delivery_guarantee(WriteMode::StagingSwap, TransactionLevel::AtomicTableSwap),
            DeliveryGuarantee::AtomicReplace
        );
        assert_eq!(
            resolve_delivery_guarantee(WriteMode::TruncateLoad, TransactionLevel::MultiStatement),
            DeliveryGuarantee::AtomicReplace
        );
        assert_eq!(
            resolve_delivery_guarantee(WriteMode::TruncateLoad, TransactionLevel::PerChunk),
            DeliveryGuarantee::AtLeastOnce
        );
        assert_eq!(
            resolve_delivery_guarantee(WriteMode::Upsert, TransactionLevel::PerChunk),
            DeliveryGuarantee::IdempotentAtLeastOnce
        );
        assert_eq!(
            resolve_delivery_guarantee(WriteMode::Merge, TransactionLevel::MultiStatement),
            DeliveryGuarantee::IdempotentAtLeastOnce
        );
        assert_eq!(
            resolve_delivery_guarantee(WriteMode::Append, TransactionLevel::MultiStatement),
            DeliveryGuarantee::AtLeastOnce
        );
    }
}
