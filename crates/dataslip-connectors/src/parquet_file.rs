use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Instant;

use async_trait::async_trait;
use futures::StreamExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalSchema, Connector, ConnectorCapabilities, DataslipError, DialectQuoter,
    FilterPredicate, JobOutcome, MemoryReservationHandle, PartitionBounds, PartitionSpec,
    PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest, RecordBatchStream,
    SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef, TargetContext,
    TransactionLevel, WriteMode, WriteStats,
};

struct NoopQuoter;

impl DialectQuoter for NoopQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        ident.to_string()
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParquetCompression {
    Zstd,
    Snappy,
    None,
}

impl ParquetCompression {
    fn to_parquet(self) -> Compression {
        match self {
            Self::Zstd => Compression::ZSTD(Default::default()),
            Self::Snappy => Compression::SNAPPY,
            Self::None => Compression::UNCOMPRESSED,
        }
    }
}

/// Local Apache Parquet connector supporting batch-by-batch streaming reads/writes.
pub struct ParquetConnector {
    id: String,
    path: PathBuf,
    compression: ParquetCompression,
    quoter: NoopQuoter,
    caps: ConnectorCapabilities,
}

impl ParquetConnector {
    pub fn new(
        id: impl Into<String>,
        path: impl AsRef<Path>,
        compression: ParquetCompression,
    ) -> Self {
        Self {
            id: id.into(),
            path: path.as_ref().to_path_buf(),
            compression,
            quoter: NoopQuoter,
            caps: ConnectorCapabilities {
                bulk_read: true,
                bulk_write: true,
                streaming_read: true,
                arrow_native_wire: true,
                durable_time_travel: false,
                persistent_staging: false,
                transactions: TransactionLevel::None,
                supported_write_modes: vec![WriteMode::TruncateLoad],
                supported_schema_policies: vec![
                    SchemaEvolutionPolicy::Strict,
                    SchemaEvolutionPolicy::IgnoreExtraSource,
                ],
                range_partitioning: false,
                row_count_verification: true,
                max_recommended_parallelism: 1,
            },
        }
    }
}

#[async_trait]
impl Connector for ParquetConnector {
    fn id(&self) -> &str {
        &self.id
    }

    fn quoter(&self) -> &dyn DialectQuoter {
        &self.quoter
    }

    fn capabilities(&self) -> &ConnectorCapabilities {
        &self.caps
    }

    async fn health_check(&self) -> Result<(), DataslipError> {
        Ok(())
    }

    async fn describe_table(&self, _table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let file = File::open(&self.path).map_err(|e| DataslipError::Io(e.to_string()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
        crate::arrow_schema_to_canonical(builder.schema().as_ref())
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for ParquetConnector {
    async fn plan_partitions(
        &self,
        _req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        Ok(vec![PartitionSpec {
            id: "p0".into(),
            bounds: PartitionBounds::FullScan,
            estimated_rows: None,
        }])
    }

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        _snapshot: Option<&dataslip_core::SnapshotHandle>,
        _mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let path = self.path.clone();
        let batch_rows = req.batch_target_rows.max(1);
        let row_limit = req.row_limit;
        let offset = req.offset;
        let projected_cols = req.columns.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<(), DataslipError> {
                let file = File::open(&path).map_err(|e| DataslipError::Io(e.to_string()))?;
                let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?
                    .with_batch_size(batch_rows);
                if !projected_cols.is_empty() {
                    let schema = builder.schema().clone();
                    let mut indices = Vec::with_capacity(projected_cols.len());
                    for col in &projected_cols {
                        let idx = schema.index_of(col).map_err(|_| {
                            DataslipError::SchemaMismatch(format!(
                                "requested column '{col}' does not exist in parquet file"
                            ))
                        })?;
                        indices.push(idx);
                    }
                    let mask =
                        parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), indices);
                    builder = builder.with_projection(mask);
                }
                let reader = builder
                    .build()
                    .map_err(|e| DataslipError::Io(e.to_string()))?;

                let mut emitted = 0u64;
                let mut offset_remaining = offset;
                for batch_res in reader {
                    if cancel.is_cancelled() {
                        return Err(DataslipError::Io("parquet read cancelled".into()));
                    }
                    let mut batch = batch_res.map_err(|e| DataslipError::Io(e.to_string()))?;
                    // Skip offset rows before emitting
                    if offset_remaining > 0 {
                        let skip = offset_remaining.min(batch.num_rows() as u64) as usize;
                        batch = batch.slice(skip, batch.num_rows() - skip);
                        offset_remaining -= skip as u64;
                        if batch.num_rows() == 0 {
                            continue;
                        }
                    }
                    if let Some(lim) = row_limit {
                        let remaining = lim.saturating_sub(emitted) as usize;
                        if remaining == 0 {
                            break;
                        }
                        if batch.num_rows() > remaining {
                            batch = batch.slice(0, remaining);
                        }
                    }
                    emitted += batch.num_rows() as u64;
                    if tx.blocking_send(Ok(batch)).is_err() {
                        return Ok(());
                    }
                    if row_limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
                Ok(())
            })();
            if let Err(e) = res {
                let _ = tx.blocking_send(Err(e));
            }
        });

        let stream = futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Box::pin(stream))
    }

    async fn fetch_max_watermark(
        &self,
        _table: &TableRef,
        _columns: &[dataslip_core::WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<dataslip_core::WatermarkValue, DataslipError> {
        Err(DataslipError::CapabilityUnsupported(
            "parquet watermark extraction arrives in Milestone 3".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for ParquetConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| DataslipError::Io(e.to_string()))?;
            }
        }
        Ok(TargetContext {
            table: req.table.clone(),
            staging_table_name: None,
            write_mode: req.write_mode,
            primary_key: req.primary_key.clone(),
        })
    }

    async fn write_partition(
        &self,
        _ctx: &TargetContext,
        _partition: &PartitionSpec,
        mut stream: RecordBatchStream,
        _mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<WriteStats, DataslipError> {
        let start = Instant::now();
        let props = WriterProperties::builder()
            .set_compression(self.compression.to_parquet())
            .build();
        let mut writer: Option<ArrowWriter<File>> = None;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("parquet write cancelled".into()));
            }
            let batch = item?;
            if writer.is_none() {
                let file =
                    File::create(&self.path).map_err(|e| DataslipError::Io(e.to_string()))?;
                writer = Some(
                    ArrowWriter::try_new(file, batch.schema(), Some(props.clone()))
                        .map_err(|e| DataslipError::Io(e.to_string()))?,
                );
            }
            if let Some(ref mut w) = writer {
                w.write(&batch)
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
                rows_written += batch.num_rows() as u64;
                bytes_written += batch.get_array_memory_size() as u64;
            }
        }

        if let Some(w) = writer {
            w.close().map_err(|e| DataslipError::Io(e.to_string()))?;
        }

        Ok(WriteStats {
            rows_written,
            bytes_written,
            duration_ms: start.elapsed().as_millis() as u64,
        })
    }

    async fn finalize_target(
        &self,
        _ctx: &TargetContext,
        _outcome: JobOutcome,
    ) -> Result<(), DataslipError> {
        Ok(())
    }

    fn replaces_schema_on_truncate(&self) -> bool {
        true
    }
}
