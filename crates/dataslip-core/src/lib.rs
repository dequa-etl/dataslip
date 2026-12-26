//! Core traits, canonical schema IR, bounded memory budget, secret redaction,
//! watermark validation, and durable checkpoint storage for `dataslip`.

pub mod auto_match;
pub mod checkpoint;
pub mod error;
pub mod memory;
pub mod retry;
pub mod schema;
pub mod secret;
pub mod traits;
pub mod transfer;
pub mod transforms;
pub mod watermark;

pub use auto_match::{
    normalize_name, rename_batch, resolve_column_matches, AutoMatchMode, MatchPlan, MatchReason,
    ResolvedColumnMatch,
};
pub use checkpoint::{
    CheckpointStore, InMemoryCheckpointStore, JobRecord, JobStatus, PartitionRecord,
    PartitionState, SqliteCheckpointStore, CHECKPOINT_SCHEMA_VERSION,
};
pub use error::DataslipError;
pub use memory::{MemoryBudget, MemoryReservationHandle};
pub use retry::{retry_with_backoff, RetryPolicy};
pub use schema::{
    job_contract_hash, CanonicalColumn, CanonicalSchema, CanonicalType, DowncastPolicy,
    NaiveTimestampMode, SchemaEvolutionPolicy, UnboundedNumericMode,
};
pub use secret::{EnvSecretProvider, SecretProvider, SecretValue};
pub use traits::{
    resolve_delivery_guarantee, Connector, ConnectorCapabilities, DeliveryGuarantee, DialectQuoter,
    FilterOp, FilterPredicate, JobOutcome, PartitionBounds, PartitionSpec, PrepareTargetRequest,
    ReadPartitionRequest, ReadPlanRequest, RecordBatchStream, SinkConnector, SnapshotConsistency,
    SnapshotHandle, SourceConnector, TableRef, TargetContext, TransactionLevel, TransferReport,
    WriteMode, WriteStats,
};
pub use transfer::{
    apply_watermark_lookback, build_watermark_filters, now_epoch_ms, TransferEngine,
    TransferRequest,
};
pub use transforms::{
    apply_batch_transforms, convert_epoch_array, resolve_transformed_schema,
    validate_transform_target_column, EpochTarget, EpochTransformSpec, EpochUnit,
};
pub use watermark::{validate_watermark_config, WatermarkColumn, WatermarkScalar, WatermarkValue};
