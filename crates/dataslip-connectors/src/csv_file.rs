use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::builder::StringBuilder;
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array, DictionaryArray,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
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

/// Detect unclosed quoted fields at EOF in CSV content (D12).
///
/// Walks the raw text tracking quote state. Returns `true` if a quoted
/// field is still open when the content ends (i.e. an odd number of
/// unescaped quote characters within a field that reaches EOF).
fn has_unclosed_quote(content: &str, _delimiter: u8) -> bool {
    let mut in_quotes = false;
    let mut chars = content.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '"' {
            if in_quotes {
                // Inside a quoted field: check if this is an escaped quote ("").
                if chars.peek() == Some(&'"') {
                    chars.next(); // consume the escaped quote
                } else {
                    in_quotes = false;
                }
            } else {
                in_quotes = true;
            }
        }
        // Newlines and delimiters do not affect quote state;
        // quoted fields may span multiple lines.
    }
    in_quotes
}

/// Local CSV connector backed by the `csv` crate (full RFC-4180 support,
/// including multiline quoted fields, escaped quotes, and custom delimiters).
pub struct CsvConnector {
    id: String,
    path: PathBuf,
    delimiter: u8,
    quoter: NoopQuoter,
    caps: ConnectorCapabilities,
}

impl CsvConnector {
    pub fn new(id: impl Into<String>, path: impl AsRef<Path>) -> Self {
        Self::with_delimiter(id, path, ',')
    }

    pub fn with_delimiter(id: impl Into<String>, path: impl AsRef<Path>, delimiter: char) -> Self {
        Self {
            id: id.into(),
            path: path.as_ref().to_path_buf(),
            delimiter: delimiter as u8,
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

fn format_dict_value(col: &dyn Array, row: usize) -> Result<String, DataslipError> {
    macro_rules! unwrap_dict {
        ($key_ty:ty) => {{
            let dict = col
                .as_any()
                .downcast_ref::<DictionaryArray<$key_ty>>()
                .unwrap();
            let key_idx = dict.keys().value(row) as usize;
            format_arrow_cell(dict.values().as_ref(), key_idx)
        }};
    }
    if let DataType::Dictionary(k, _) = col.data_type() {
        return match k.as_ref() {
            DataType::Int8 => unwrap_dict!(arrow_array::types::Int8Type),
            DataType::Int16 => unwrap_dict!(arrow_array::types::Int16Type),
            DataType::Int32 => unwrap_dict!(arrow_array::types::Int32Type),
            DataType::Int64 => unwrap_dict!(arrow_array::types::Int64Type),
            DataType::UInt8 => unwrap_dict!(arrow_array::types::UInt8Type),
            DataType::UInt16 => unwrap_dict!(arrow_array::types::UInt16Type),
            DataType::UInt32 => unwrap_dict!(arrow_array::types::UInt32Type),
            DataType::UInt64 => unwrap_dict!(arrow_array::types::UInt64Type),
            other => Err(DataslipError::SchemaMismatch(format!(
                "unsupported Dictionary key type for CSV write: {other:?}"
            ))),
        };
    }
    Err(DataslipError::SchemaMismatch(format!(
        "expected Dictionary array, got {:?}",
        col.data_type()
    )))
}

pub(crate) fn format_arrow_cell(col: &dyn Array, row: usize) -> Result<String, DataslipError> {
    if col.is_null(row) {
        return Ok(String::new());
    }
    let cell = match col.data_type() {
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap()
            .value(row)
            .to_string(),
        DataType::Date32 => {
            let days = col
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(row);
            chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163)
                .map(|d| d.format("%Y-%m-%d").to_string())
                .unwrap_or_else(|| days.to_string())
        }
        DataType::Date64 => {
            let ms = col
                .as_any()
                .downcast_ref::<Date64Array>()
                .unwrap()
                .value(row);
            chrono::DateTime::from_timestamp_millis(ms)
                .map(|dt| dt.format("%Y-%m-%d").to_string())
                .unwrap_or_else(|| ms.to_string())
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .unwrap()
                .value(row);
            chrono::DateTime::from_timestamp(v, 0)
                .map(|dt| dt.to_rfc3339())
                .unwrap_or_else(|| v.to_string())
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .value(row);
            chrono::DateTime::from_timestamp_millis(v)
                .map(|dt| dt.to_rfc3339())
                .unwrap_or_else(|| v.to_string())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(row);
            chrono::DateTime::from_timestamp_micros(v)
                .map(|dt| dt.to_rfc3339())
                .unwrap_or_else(|| v.to_string())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .value(row);
            chrono::DateTime::from_timestamp_nanos(v).to_rfc3339()
        }
        DataType::Decimal128(_, scale) => {
            let a = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let v = a.value(row);
            if *scale <= 0 {
                v.to_string()
            } else {
                let s = v.abs().to_string();
                let sc = *scale as usize;
                let sign = if v < 0 { "-" } else { "" };
                if s.len() <= sc {
                    format!("{sign}0.{}{s}", "0".repeat(sc - s.len()))
                } else {
                    let (int_part, frac_part) = s.split_at(s.len() - sc);
                    format!("{sign}{int_part}.{frac_part}")
                }
            }
        }
        DataType::Binary => {
            let b = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(row);
            format!(
                "0x{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            )
        }
        DataType::LargeBinary => {
            let b = col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(row);
            format!(
                "0x{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            )
        }
        DataType::FixedSizeBinary(_) => {
            let b = col
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap()
                .value(row);
            format!(
                "0x{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            )
        }
        DataType::Dictionary(_, _) => format_dict_value(col, row)?,
        other => {
            return Err(DataslipError::SchemaMismatch(format!(
                "unsupported Arrow type for CSV write: {other:?}"
            )))
        }
    };
    Ok(cell)
}

#[async_trait]
impl Connector for CsvConnector {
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
        let mut rdr = csv::ReaderBuilder::new()
            .delimiter(self.delimiter)
            .from_path(&self.path)
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        let headers = rdr
            .headers()
            .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
        if headers.is_empty() {
            return Err(DataslipError::SchemaMismatch(
                "CSV file is empty or missing header row".into(),
            ));
        }
        let columns = headers
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let clean = if i == 0 {
                    name.strip_prefix('\u{FEFF}').unwrap_or(name)
                } else {
                    name
                };
                CanonicalColumn {
                    name: clean.to_string(),
                    data_type: CanonicalType::Utf8,
                    nullable: true,
                    is_primary_key: false,
                }
            })
            .collect();
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for CsvConnector {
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
        if !req.filters.is_empty() {
            return Err(DataslipError::CapabilityUnsupported(
                "CSV source does not support pushdown filters".into(),
            ));
        }
        let path = self.path.clone();
        let delim = self.delimiter;
        let batch_rows = req.batch_target_rows.max(1);
        let row_limit = req.row_limit;
        let offset = req.offset;
        let requested_cols = req.columns.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<(), DataslipError> {
                // Read raw file content to detect unclosed quotes at EOF (D12).
                let raw_bytes =
                    std::fs::read(&path).map_err(|e| DataslipError::Io(e.to_string()))?;
                let raw_content = std::str::from_utf8(&raw_bytes).map_err(|e| {
                    DataslipError::EncodingViolation(format!("invalid UTF-8 in CSV file: {e}"))
                })?;
                if has_unclosed_quote(raw_content, delim) {
                    return Err(DataslipError::EncodingViolation(
                        "unclosed quoted field at end of CSV file".into(),
                    ));
                }
                let mut rdr = csv::ReaderBuilder::new()
                    .delimiter(delim)
                    .from_reader(raw_content.as_bytes());
                let all_headers: Vec<String> = rdr
                    .headers()
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?
                    .iter()
                    .enumerate()
                    .map(|(i, h)| {
                        if i == 0 {
                            h.strip_prefix('\u{FEFF}').unwrap_or(h).to_string()
                        } else {
                            h.to_string()
                        }
                    })
                    .collect();

                let indices: Vec<usize> = requested_cols
                    .iter()
                    .map(|name| {
                        all_headers.iter().position(|h| h == name).ok_or_else(|| {
                            DataslipError::SchemaMismatch(format!("CSV column '{name}' not found"))
                        })
                    })
                    .collect::<Result<Vec<_>, DataslipError>>()?;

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
                let mut offset_remaining = offset;

                for (emitted_idx, record_res) in rdr.records().enumerate() {
                    let emitted = (emitted_idx + 1) as u64;
                    if cancel.is_cancelled() {
                        return Err(DataslipError::Io("csv read cancelled".into()));
                    }
                    let record =
                        record_res.map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    // Skip offset rows
                    if offset_remaining > 0 {
                        offset_remaining -= 1;
                        continue;
                    }
                    for (bi, &ci) in indices.iter().enumerate() {
                        // D8: CSV `""` (empty field) round-trips as SQL `NULL`. An empty field is
                        // read back as `NULL`, and a `NULL` cell is written as an empty field
                        // (`format_arrow_cell` returns `""` for null, lines 114-116). This means
                        // CSV cannot distinguish a true empty string from `NULL` on round-trip.
                        match record.get(ci) {
                            Some(v) if !v.is_empty() => builders[bi].append_value(v),
                            _ => builders[bi].append_null(),
                        }
                    }
                    count += 1;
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
            "CSV watermark extraction is not supported".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for CsvConnector {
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
        let write_header = ctx.write_mode != WriteMode::Append
            || !self.path.exists()
            || file.metadata().map(|m| m.len() == 0).unwrap_or(true);
        let mut writer = csv::WriterBuilder::new()
            .delimiter(self.delimiter)
            .from_writer(BufWriter::new(file));
        let mut wrote_header = !write_header;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("csv write cancelled".into()));
            }
            let batch = item?;
            if !wrote_header {
                let batch_schema = batch.schema();
                let hdr: Vec<&str> = batch_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                writer
                    .write_record(&hdr)
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
                wrote_header = true;
            }
            let mut row_buf = Vec::with_capacity(batch.num_columns());
            for r in 0..batch.num_rows() {
                row_buf.clear();
                for c in 0..batch.num_columns() {
                    let col = batch.column(c);
                    row_buf.push(format_arrow_cell(col.as_ref(), r)?);
                }
                writer
                    .write_record(&row_buf)
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
            }
            rows_written += batch.num_rows() as u64;
            bytes_written += batch.get_array_memory_size() as u64;
        }
        writer
            .into_inner()
            .map_err(|e| DataslipError::Io(e.to_string()))?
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
