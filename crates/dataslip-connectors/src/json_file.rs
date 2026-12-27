use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::builder::StringBuilder;
use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef,
    TargetContext, TransactionLevel, WriteMode, WriteStats,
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

/// Local NDJSON (newline-delimited JSON) connector supporting batch-by-batch streaming.
pub struct NdjsonConnector {
    id: String,
    path: PathBuf,
    quoter: NoopQuoter,
    caps: ConnectorCapabilities,
}

impl NdjsonConnector {
    pub fn new(id: impl Into<String>, path: impl AsRef<Path>) -> Self {
        Self {
            id: id.into(),
            path: path.as_ref().to_path_buf(),
            quoter: NoopQuoter,
            caps: ConnectorCapabilities {
                bulk_read: true,
                bulk_write: true,
                streaming_read: true,
                arrow_native_wire: false,
                durable_time_travel: false,
                persistent_staging: false,
                transactions: TransactionLevel::None,
                supported_write_modes: vec![WriteMode::Append, WriteMode::TruncateLoad],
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
impl Connector for NdjsonConnector {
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
        let mut reader = BufReader::new(file);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
        let obj: serde_json::Value = serde_json::from_str(line.trim())
            .map_err(|e| DataslipError::SchemaMismatch(format!("invalid NDJSON line: {e}")))?;
        let map = obj.as_object().ok_or_else(|| {
            DataslipError::SchemaMismatch("NDJSON rows must be JSON objects".into())
        })?;
        let columns = map
            .keys()
            .map(|k| CanonicalColumn {
                name: k.clone(),
                data_type: CanonicalType::Utf8,
                nullable: true,
                is_primary_key: false,
            })
            .collect();
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for NdjsonConnector {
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
        let requested_cols = req.columns.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<(), DataslipError> {
                let file = File::open(&path).map_err(|e| DataslipError::Io(e.to_string()))?;
                let mut reader = BufReader::new(file);
                let arrow_schema = Arc::new(Schema::new(
                    requested_cols
                        .iter()
                        .map(|n| Field::new(n, DataType::Utf8, true))
                        .collect::<Vec<_>>(),
                ));
                let mut builders: Vec<StringBuilder> = requested_cols
                    .iter()
                    .map(|_| StringBuilder::with_capacity(batch_rows, batch_rows * 16))
                    .collect();
                let mut count = 0usize;
                let mut emitted = 0u64;
                let mut offset_remaining = offset;
                let mut line = String::new();

                loop {
                    line.clear();
                    let n = reader
                        .read_line(&mut line)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    if cancel.is_cancelled() {
                        return Err(DataslipError::Io("ndjson read cancelled".into()));
                    }
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    // Skip offset rows
                    if offset_remaining > 0 {
                        offset_remaining -= 1;
                        continue;
                    }
                    let obj: serde_json::Value = serde_json::from_str(trimmed).map_err(|e| {
                        DataslipError::SchemaMismatch(format!("invalid NDJSON line: {e}"))
                    })?;
                    for (bi, col_name) in requested_cols.iter().enumerate() {
                        match obj.get(col_name) {
                            None => {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "NDJSON row missing requested column '{col_name}'"
                                )));
                            }
                            Some(serde_json::Value::Null) => builders[bi].append_null(),
                            Some(serde_json::Value::String(s)) => builders[bi].append_value(s),
                            Some(other) => builders[bi].append_value(other.to_string()),
                        }
                    }
                    count += 1;
                    emitted += 1;
                    if count >= batch_rows {
                        let arrays: Vec<Arc<dyn Array>> = builders
                            .into_iter()
                            .map(|mut b| Arc::new(b.finish()) as Arc<dyn Array>)
                            .collect();
                        let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), arrays)
                            .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
                        if tx.blocking_send(Ok(batch)).is_err() {
                            return Ok(());
                        }
                        builders = requested_cols
                            .iter()
                            .map(|_| StringBuilder::with_capacity(batch_rows, batch_rows * 16))
                            .collect();
                        count = 0;
                    }
                    if row_limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
                if count > 0 {
                    let arrays: Vec<Arc<dyn Array>> = builders
                        .into_iter()
                        .map(|mut b| Arc::new(b.finish()) as Arc<dyn Array>)
                        .collect();
                    let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), arrays)
                        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
                    let _ = tx.blocking_send(Ok(batch));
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
            "NDJSON watermark extraction is not supported".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for NdjsonConnector {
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
        ctx: &TargetContext,
        _partition: &PartitionSpec,
        mut stream: RecordBatchStream,
        _mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<WriteStats, DataslipError> {
        let start = Instant::now();
        let file = if ctx.write_mode == WriteMode::Append && self.path.exists() {
            std::fs::OpenOptions::new()
                .append(true)
                .open(&self.path)
                .map_err(|e| DataslipError::Io(e.to_string()))?
        } else {
            File::create(&self.path).map_err(|e| DataslipError::Io(e.to_string()))?
        };
        let mut writer = BufWriter::new(file);
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("ndjson write cancelled".into()));
            }
            let batch = item?;
            let schema = batch.schema();
            for r in 0..batch.num_rows() {
                let mut map = serde_json::Map::with_capacity(batch.num_columns());
                for c in 0..batch.num_columns() {
                    let name = schema.field(c).name().clone();
                    let col = batch.column(c);
                    let val = if col.is_null(r) {
                        serde_json::Value::Null
                    } else {
                        match col.data_type() {
                            DataType::Int64 => serde_json::json!(col
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(r)),
                            DataType::Float64 => serde_json::json!(col
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .unwrap()
                                .value(r)),
                            // Non-finite Float32 (`NaN`/`Inf`/`-Inf`) serializes as JSON `null`,
                            // mirroring Float64. JSON has no NaN/Infinity literal, so `null` is the
                            // only JSON-correct representation (D7: NDJSON non-finite Float policy).
                            DataType::Float32 => serde_json::json!(col
                                .as_any()
                                .downcast_ref::<Float32Array>()
                                .unwrap()
                                .value(r)),
                            DataType::Boolean => serde_json::json!(col
                                .as_any()
                                .downcast_ref::<BooleanArray>()
                                .unwrap()
                                .value(r)),
                            DataType::Utf8 => serde_json::json!(col
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(r)),
                            _ => serde_json::Value::String(crate::csv_file::format_arrow_cell(
                                col.as_ref(),
                                r,
                            )?),
                        }
                    };
                    map.insert(name, val);
                }
                let line =
                    serde_json::to_string(&map).map_err(|e| DataslipError::Io(e.to_string()))?;
                writeln!(writer, "{line}").map_err(|e| DataslipError::Io(e.to_string()))?;
            }
            rows_written += batch.num_rows() as u64;
            bytes_written += batch.get_array_memory_size() as u64;
        }
        writer
            .flush()
            .map_err(|e| DataslipError::Io(e.to_string()))?;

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

    fn is_untyped_file_sink(&self) -> bool {
        true
    }
}
