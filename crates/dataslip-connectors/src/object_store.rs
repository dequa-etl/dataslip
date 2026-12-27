use std::io::{BufRead, Cursor, Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow_array::Array;
use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalSchema, Connector, ConnectorCapabilities, DataslipError, DialectQuoter,
    FilterPredicate, JobOutcome, MemoryReservationHandle, PartitionBounds, PartitionSpec,
    PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest, RecordBatchStream,
    SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef, TargetContext,
    TransactionLevel, WriteMode, WriteStats,
};

/// Serialization format for an object stored in object storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObjectFormat {
    Parquet,
    Csv,
    Ndjson,
}

impl ObjectFormat {
    /// Infer the format from the object key's file extension.
    #[allow(dead_code)]
    pub fn from_key(key: &str) -> Option<Self> {
        let ext = std::path::Path::new(key)
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase());
        match ext.as_deref() {
            Some("parquet") | Some("pq") => Some(Self::Parquet),
            Some("csv") => Some(Self::Csv),
            Some("ndjson") | Some("jsonl") | Some("json") => Some(Self::Ndjson),
            _ => None,
        }
    }
}

/// Default compression for Parquet objects written to object storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObjectCompression {
    Zstd,
    Snappy,
    None,
}

impl ObjectCompression {
    fn to_parquet(self) -> Compression {
        match self {
            Self::Zstd => Compression::ZSTD(Default::default()),
            Self::Snappy => Compression::SNAPPY,
            Self::None => Compression::UNCOMPRESSED,
        }
    }
}

/// Object storage connector (S3, GCS, Azure Blob, OSS, local filesystem).
///
/// Accepts a full object URI such as `s3://bucket/path/to/data.parquet`,
/// `gs://bucket/path/to/data.parquet`, or `az://container/path/to/data.parquet`.
/// Credentials are picked up from the environment (e.g. `AWS_ACCESS_KEY_ID`,
/// `AZURE_STORAGE_ACCOUNT_KEY`, etc.) via `object_store`.
///
/// Object storage objects are immutable, so `Append` reads the existing object
/// (if present), combines it with the new rows, and rewrites the whole object.
/// `TransactionLevel::None` — no multi-statement transactions on object storage.
pub struct ObjectStoreConnector {
    id: String,
    #[allow(dead_code)]
    uri: String,
    #[allow(dead_code)]
    bucket: String,
    key: String,
    format: ObjectFormat,
    compression: ObjectCompression,
    store: Arc<dyn ObjectStore>,
    quoter: NoopQuoter,
    caps: ConnectorCapabilities,
    /// Temp file accumulating rows written during `write_partition`, uploaded in
    /// `finalize_target`. `Mutex` allows shared `Arc<dyn Connector>` usage.
    temp_file: Arc<Mutex<Option<NamedTempFile>>>,
}

struct NoopQuoter;

impl DialectQuoter for NoopQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        ident.to_string()
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }
}

impl ObjectStoreConnector {
    pub fn new(
        id: impl Into<String>,
        uri: impl Into<String>,
        format: ObjectFormat,
        compression: ObjectCompression,
    ) -> Result<Self, DataslipError> {
        let uri = uri.into();
        let parsed = parse_object_uri(&uri)?;
        let store = build_object_store(&parsed.scheme, &parsed.bucket)?;

        Ok(Self {
            id: id.into(),
            uri,
            bucket: parsed.bucket,
            key: parsed.key,
            format,
            compression,
            store: Arc::new(store),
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
            temp_file: Arc::new(Mutex::new(None)),
        })
    }

    /// Read the full object bytes from object storage.
    async fn get_object_bytes(&self) -> Result<Vec<u8>, DataslipError> {
        let path = ObjectPath::from(&self.key[..]);
        let get_result = self.store.get(&path).await.map_err(|e| {
            DataslipError::Io(format!("object_store get '{key}': {e}", key = self.key))
        })?;
        let bytes = get_result.bytes().await.map_err(|e| {
            DataslipError::Io(format!("object_store read '{key}': {e}", key = self.key))
        })?;
        Ok(bytes.to_vec())
    }

    /// Upload bytes to the object key.
    async fn put_object_bytes(&self, bytes: Vec<u8>) -> Result<(), DataslipError> {
        let path = ObjectPath::from(&self.key[..]);
        self.store.put(&path, bytes.into()).await.map_err(|e| {
            DataslipError::Io(format!("object_store put '{key}': {e}", key = self.key))
        })?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct ParsedObjectUri {
    pub scheme: String,
    pub bucket: String,
    pub key: String,
}

/// Parse `s3://bucket/key`, `gs://bucket/key`, `az://container/key` into components.
pub fn parse_object_uri(uri: &str) -> Result<ParsedObjectUri, DataslipError> {
    let (scheme, rest) = uri.split_once("://").ok_or_else(|| {
        DataslipError::ConfigInvalid(format!(
            "object URI '{uri}' missing scheme (expected s3://, gs://, az://)"
        ))
    })?;
    let (bucket, key) = rest.split_once('/').ok_or_else(|| {
        DataslipError::ConfigInvalid(format!(
            "object URI '{uri}' missing bucket (expected s3://bucket/key)"
        ))
    })?;
    if bucket.is_empty() {
        return Err(DataslipError::ConfigInvalid(format!(
            "object URI '{uri}' has empty bucket"
        )));
    }
    Ok(ParsedObjectUri {
        scheme: scheme.to_string(),
        bucket: bucket.to_string(),
        key: key.to_string(),
    })
}

/// Build an `object_store::ObjectStore` from the scheme and bucket.
fn build_object_store(scheme: &str, bucket: &str) -> Result<Box<dyn ObjectStore>, DataslipError> {
    match scheme {
        "s3" => {
            let builder = object_store::aws::AmazonS3Builder::new().with_bucket_name(bucket);
            builder
                .build()
                .map(|s| Box::new(s) as Box<dyn ObjectStore>)
                .map_err(|e| {
                    DataslipError::ConfigInvalid(format!("object_store S3 bucket '{bucket}': {e}"))
                })
        }
        "gs" | "gcs" => {
            let builder =
                object_store::gcp::GoogleCloudStorageBuilder::new().with_bucket_name(bucket);
            builder
                .build()
                .map(|s| Box::new(s) as Box<dyn ObjectStore>)
                .map_err(|e| {
                    DataslipError::ConfigInvalid(format!("object_store GCS bucket '{bucket}': {e}"))
                })
        }
        "az" | "azure" | "wasbs" => {
            let builder =
                object_store::azure::MicrosoftAzureBuilder::new().with_container_name(bucket);
            builder
                .build()
                .map(|s| Box::new(s) as Box<dyn ObjectStore>)
                .map_err(|e| {
                    DataslipError::ConfigInvalid(format!(
                        "object_store Azure container '{bucket}': {e}"
                    ))
                })
        }
        "local" | "file" => {
            Ok(Box::new(object_store::local::LocalFileSystem::new()) as Box<dyn ObjectStore>)
        }
        other => Err(DataslipError::ConfigInvalid(format!(
            "unsupported object store scheme '{other}' (expected s3, gs/gcs, az/azure, local)"
        ))),
    }
}

#[async_trait]
impl Connector for ObjectStoreConnector {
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
        // A successful get (object exists) or a 404 both mean the store is reachable.
        let path = ObjectPath::from(&self.key[..]);
        match self.store.get(&path).await {
            Ok(_) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(DataslipError::Io(format!(
                "object_store health check '{key}': {e}",
                key = self.key
            ))),
        }
    }

    async fn describe_table(&self, _table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let bytes = self.get_object_bytes().await?;
        match self.format {
            ObjectFormat::Parquet => {
                let mut temp =
                    NamedTempFile::new().map_err(|e| DataslipError::Io(e.to_string()))?;
                use std::io::Write as _;
                temp.write_all(&bytes)
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
                let file = std::fs::File::open(temp.path())
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
                let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
                crate::arrow_schema_to_canonical(reader.schema().as_ref())
            }
            ObjectFormat::Csv | ObjectFormat::Ndjson => Err(DataslipError::SchemaMismatch(
                "CSV/NDJSON describe_table is not yet supported for object storage; use Parquet"
                    .into(),
            )),
        }
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for ObjectStoreConnector {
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
        let format = self.format;
        let key = self.key.clone();
        let store = Arc::clone(&self.store);
        let batch_rows = req.batch_target_rows.max(1);
        let row_limit = req.row_limit;
        let offset = req.offset;
        let projected_cols = req.columns.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Handle::current();
            let res = rt.block_on(async {
                let path = ObjectPath::from(&key[..]);
                let get_result = store
                    .get(&path)
                    .await
                    .map_err(|e| DataslipError::Io(format!("object_store get '{key}': {e}")))?;
                get_result
                    .bytes()
                    .await
                    .map(|b| b.to_vec())
                    .map_err(|e| DataslipError::Io(format!("object_store read '{key}': {e}")))
            });

            let bytes = match res {
                Ok(b) => b,
                Err(e) => {
                    let _ = tx.blocking_send(Err(e));
                    return Ok::<(), DataslipError>(());
                }
            };

            let send_result = match format {
                ObjectFormat::Parquet => read_parquet_batches(
                    bytes,
                    batch_rows,
                    &projected_cols,
                    row_limit,
                    offset,
                    cancel,
                    &tx,
                ),
                ObjectFormat::Csv => read_csv_batches(
                    &bytes,
                    batch_limit_rows(batch_rows),
                    row_limit,
                    offset,
                    cancel,
                    &tx,
                ),
                ObjectFormat::Ndjson => read_ndjson_batches(
                    &bytes,
                    batch_limit_rows(batch_rows),
                    row_limit,
                    offset,
                    cancel,
                    &tx,
                ),
            };
            if let Err(e) = send_result {
                let _ = tx.blocking_send(Err(e));
            }
            Ok(())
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
            "object store watermark extraction arrives in Milestone 3".into(),
        ))
    }
}

fn batch_limit_rows(batch_target_rows: usize) -> usize {
    batch_target_rows.max(1)
}

/// Read Parquet bytes and stream RecordBatches.
/// Writes bytes to a temp file first (parquet's ChunkReader requires a seekable
/// file handle, not an in-memory cursor).
fn read_parquet_batches(
    bytes: Vec<u8>,
    batch_rows: usize,
    _projected_cols: &[String],
    row_limit: Option<u64>,
    offset: u64,
    cancel: CancellationToken,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch, DataslipError>>,
) -> Result<(), DataslipError> {
    let mut temp = NamedTempFile::new().map_err(|e| DataslipError::Io(e.to_string()))?;
    use std::io::Write as _;
    temp.write_all(&bytes)
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    let file = std::fs::File::open(temp.path()).map_err(|e| DataslipError::Io(e.to_string()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?
        .with_batch_size(batch_rows)
        .build()
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    stream_parquet_reader(reader, row_limit, offset, cancel, tx)
}

fn stream_parquet_reader(
    reader: parquet::arrow::arrow_reader::ParquetRecordBatchReader,
    row_limit: Option<u64>,
    offset: u64,
    cancel: CancellationToken,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch, DataslipError>>,
) -> Result<(), DataslipError> {
    let mut emitted = 0u64;
    let mut offset_remaining = offset;
    for batch_res in reader {
        if cancel.is_cancelled() {
            return Err(DataslipError::Io("object store read cancelled".into()));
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
}

/// Read CSV bytes (one row per RecordBatch) and stream.
#[allow(clippy::explicit_counter_loop)]
fn read_csv_batches(
    bytes: &[u8],
    _batch_rows: usize,
    row_limit: Option<u64>,
    offset: u64,
    cancel: CancellationToken,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch, DataslipError>>,
) -> Result<(), DataslipError> {
    let mut rdr = csv::ReaderBuilder::new().from_reader(Cursor::new(bytes));
    let headers = rdr
        .headers()
        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
    let headers: Vec<String> = headers.iter().map(|h| h.to_string()).collect();
    let mut emitted = 0u64;
    let mut offset_remaining = offset;
    for result in rdr.records() {
        if cancel.is_cancelled() {
            return Err(DataslipError::Io("object store read cancelled".into()));
        }
        let record = result.map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
        // Skip offset rows
        if offset_remaining > 0 {
            offset_remaining -= 1;
            continue;
        }
        let schema_fields: Vec<arrow_schema::Field> = headers
            .iter()
            .map(|h| arrow_schema::Field::new(h, arrow_schema::DataType::Utf8, true))
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(schema_fields));
        let mut builders: Vec<arrow_array::builder::StringBuilder> = headers
            .iter()
            .map(|_| arrow_array::builder::StringBuilder::with_capacity(1, 16))
            .collect();
        for (i, _h) in headers.iter().enumerate() {
            builders[i].append_option(record.get(i).map(|s| s.to_string()).as_deref());
        }
        let arrays: Vec<Arc<dyn arrow_array::Array>> = builders
            .into_iter()
            .map(|mut b| Arc::new(b.finish()) as Arc<dyn arrow_array::Array>)
            .collect();
        let batch = arrow_array::RecordBatch::try_new(schema, arrays)
            .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
        emitted += 1;
        if tx.blocking_send(Ok(batch)).is_err() {
            return Ok(());
        }
        if row_limit.is_some_and(|l| emitted >= l) {
            break;
        }
    }
    Ok(())
}

/// Read NDJSON bytes (one row per RecordBatch) and stream.
#[allow(clippy::explicit_counter_loop)]
fn read_ndjson_batches(
    bytes: &[u8],
    _batch_rows: usize,
    row_limit: Option<u64>,
    offset: u64,
    cancel: CancellationToken,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch, DataslipError>>,
) -> Result<(), DataslipError> {
    let mut emitted = 0u64;
    let mut offset_remaining = offset;
    for line_result in bytes.lines() {
        if cancel.is_cancelled() {
            return Err(DataslipError::Io("object store read cancelled".into()));
        }
        let line = line_result.map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Skip offset rows
        if offset_remaining > 0 {
            offset_remaining -= 1;
            continue;
        }
        let obj: serde_json::Value = serde_json::from_str(trimmed)
            .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
        let map = obj.as_object().ok_or_else(|| {
            DataslipError::SchemaMismatch("NDJSON rows must be JSON objects".into())
        })?;
        let keys: Vec<String> = map.keys().cloned().collect();
        let schema_fields: Vec<arrow_schema::Field> = keys
            .iter()
            .map(|k| arrow_schema::Field::new(k, arrow_schema::DataType::Utf8, true))
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(schema_fields));
        let mut builders: Vec<arrow_array::builder::StringBuilder> = keys
            .iter()
            .map(|_| arrow_array::builder::StringBuilder::with_capacity(1, 16))
            .collect();
        for (i, k) in keys.iter().enumerate() {
            let val = map.get(k).and_then(|v| v.as_str()).map(|s| s.to_string());
            builders[i].append_option(val.as_deref());
        }
        let arrays: Vec<Arc<dyn arrow_array::Array>> = builders
            .into_iter()
            .map(|mut b| Arc::new(b.finish()) as Arc<dyn arrow_array::Array>)
            .collect();
        let batch = arrow_array::RecordBatch::try_new(schema, arrays)
            .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
        emitted += 1;
        if tx.blocking_send(Ok(batch)).is_err() {
            return Ok(());
        }
        if row_limit.is_some_and(|l| emitted >= l) {
            break;
        }
    }
    Ok(())
}

#[async_trait]
impl SinkConnector for ObjectStoreConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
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
        let format = self.format;
        let compression = self.compression;
        let temp_file = Arc::clone(&self.temp_file);

        // Drain the stream into a temp file in the requested format.
        let (rows_written, bytes_written) = {
            let mut temp = temp_file
                .lock()
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            *temp = Some(NamedTempFile::new().map_err(|e| DataslipError::Io(e.to_string()))?);
            let temp_ref = temp.as_mut().unwrap();

            let mut rows = 0u64;
            let mut bytes = 0u64;
            let mut wrote_header = false;

            while let Some(item) = futures::executor::block_on(stream.next()) {
                if cancel.is_cancelled() {
                    return Err(DataslipError::Io("object store write cancelled".into()));
                }
                let batch = item?;
                match format {
                    ObjectFormat::Parquet => {
                        // Parquet: write the whole object in one shot (first batch only
                        // sets the schema; object_store objects are immutable so append
                        // is handled in finalize_target by rewriting).
                        let props = WriterProperties::builder()
                            .set_compression(compression.to_parquet())
                            .build();
                        let file = temp_ref
                            .as_file()
                            .try_clone()
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        let mut w = ArrowWriter::try_new(file, batch.schema(), Some(props.clone()))
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        w.write(&batch)
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        w.close().map_err(|e| DataslipError::Io(e.to_string()))?;
                        rows += batch.num_rows() as u64;
                        bytes += batch.get_array_memory_size() as u64;
                    }
                    ObjectFormat::Csv => {
                        let file = temp_ref
                            .as_file()
                            .try_clone()
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        let mut writer = csv::WriterBuilder::new().from_writer(file);
                        if !wrote_header {
                            let schema = batch.schema();
                            let hdr: Vec<&str> =
                                schema.fields().iter().map(|f| f.name().as_str()).collect();
                            writer
                                .write_record(&hdr)
                                .map_err(|e| DataslipError::Io(e.to_string()))?;
                            wrote_header = true;
                        }
                        for r in 0..batch.num_rows() {
                            let mut row_buf = Vec::with_capacity(batch.num_columns());
                            for c in 0..batch.num_columns() {
                                let col = batch.column(c);
                                row_buf.push(crate::csv_file::format_arrow_cell(col.as_ref(), r)?);
                            }
                            writer
                                .write_record(&row_buf)
                                .map_err(|e| DataslipError::Io(e.to_string()))?;
                        }
                        rows += batch.num_rows() as u64;
                        bytes += batch.get_array_memory_size() as u64;
                    }
                    ObjectFormat::Ndjson => {
                        for r in 0..batch.num_rows() {
                            let mut map = serde_json::Map::with_capacity(batch.num_columns());
                            for c in 0..batch.num_columns() {
                                let name = batch.schema().field(c).name().clone();
                                let col = batch.column(c);
                                let val = if col.is_null(r) {
                                    serde_json::Value::Null
                                } else {
                                    match col.data_type() {
                                        arrow_schema::DataType::Int64 => serde_json::json!(col
                                            .as_any()
                                            .downcast_ref::<arrow_array::Int64Array>()
                                            .unwrap()
                                            .value(r)),
                                        arrow_schema::DataType::Float64 => serde_json::json!(col
                                            .as_any()
                                            .downcast_ref::<arrow_array::Float64Array>()
                                            .unwrap()
                                            .value(r)),
                                        arrow_schema::DataType::Boolean => serde_json::json!(col
                                            .as_any()
                                            .downcast_ref::<arrow_array::BooleanArray>()
                                            .unwrap()
                                            .value(r)),
                                        arrow_schema::DataType::Utf8 => serde_json::json!(col
                                            .as_any()
                                            .downcast_ref::<arrow_array::StringArray>()
                                            .unwrap()
                                            .value(r)),
                                        _ => serde_json::Value::String(
                                            crate::csv_file::format_arrow_cell(col.as_ref(), r)?,
                                        ),
                                    }
                                };
                                map.insert(name, val);
                            }
                            let line = serde_json::to_string(&map)
                                .map_err(|e| DataslipError::Io(e.to_string()))?;
                            writeln!(temp_ref.as_file(), "{line}")
                                .map_err(|e| DataslipError::Io(e.to_string()))?;
                        }
                        rows += batch.num_rows() as u64;
                        bytes += batch.get_array_memory_size() as u64;
                    }
                }
            }
            (rows, bytes)
        };

        Ok(WriteStats {
            rows_written,
            bytes_written,
            duration_ms: start.elapsed().as_millis() as u64,
        })
    }

    async fn finalize_target(
        &self,
        ctx: &TargetContext,
        _outcome: JobOutcome,
    ) -> Result<(), DataslipError> {
        let temp_file = Arc::clone(&self.temp_file);

        // Take ownership of the temp file. Scope the lock so the MutexGuard is
        // dropped before any .await point (MutexGuard is not Send).
        let temp_opt = {
            let mut guard = temp_file
                .lock()
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            guard.take()
        };
        let Some(temp) = temp_opt else {
            // Nothing written — for TruncateLoad this is a no-op (empty object not created).
            return Ok(());
        };

        // Flush and sync the temp file.
        temp.as_file()
            .sync_all()
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        let temp_path = temp.path().to_path_buf();

        // Read temp file bytes.
        let mut file =
            std::fs::File::open(&temp_path).map_err(|e| DataslipError::Io(e.to_string()))?;
        let mut new_bytes = Vec::new();
        file.read_to_end(&mut new_bytes)
            .map_err(|e| DataslipError::Io(e.to_string()))?;

        // For Append mode, prepend existing object bytes.
        let final_bytes = if ctx.write_mode == WriteMode::Append {
            match self.get_object_bytes().await {
                Ok(existing) => {
                    let mut combined = existing;
                    combined.extend_from_slice(&new_bytes);
                    combined
                }
                Err(_) => new_bytes, // object doesn't exist yet
            }
        } else {
            new_bytes
        };

        self.put_object_bytes(final_bytes).await?;

        // Clean up temp file.
        let _ = std::fs::remove_file(&temp_path);

        Ok(())
    }

    fn replaces_schema_on_truncate(&self) -> bool {
        true
    }

    fn is_untyped_file_sink(&self) -> bool {
        matches!(self.format, ObjectFormat::Csv | ObjectFormat::Ndjson)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_object_uri_s3() {
        let parsed = parse_object_uri("s3://my-bucket/path/to/data.parquet").unwrap();
        assert_eq!(parsed.scheme, "s3");
        assert_eq!(parsed.bucket, "my-bucket");
        assert_eq!(parsed.key, "path/to/data.parquet");
    }

    #[test]
    fn test_parse_object_uri_gs() {
        let parsed = parse_object_uri("gs://my-bucket/data.parquet").unwrap();
        assert_eq!(parsed.scheme, "gs");
        assert_eq!(parsed.bucket, "my-bucket");
        assert_eq!(parsed.key, "data.parquet");
    }

    #[test]
    fn test_parse_object_uri_az() {
        let parsed = parse_object_uri("az://my-container/folder/file.ndjson").unwrap();
        assert_eq!(parsed.scheme, "az");
        assert_eq!(parsed.bucket, "my-container");
        assert_eq!(parsed.key, "folder/file.ndjson");
    }

    #[test]
    fn test_object_format_from_key() {
        assert_eq!(
            ObjectFormat::from_key("data.parquet"),
            Some(ObjectFormat::Parquet)
        );
        assert_eq!(
            ObjectFormat::from_key("data.pq"),
            Some(ObjectFormat::Parquet)
        );
        assert_eq!(ObjectFormat::from_key("data.csv"), Some(ObjectFormat::Csv));
        assert_eq!(
            ObjectFormat::from_key("data.ndjson"),
            Some(ObjectFormat::Ndjson)
        );
        assert_eq!(
            ObjectFormat::from_key("data.jsonl"),
            Some(ObjectFormat::Ndjson)
        );
        assert_eq!(ObjectFormat::from_key("data.txt"), None);
    }

    #[test]
    fn test_parse_object_uri_missing_scheme() {
        let err = parse_object_uri("/local/path/data.parquet").unwrap_err();
        assert!(matches!(err, DataslipError::ConfigInvalid(_)));
    }

    #[test]
    fn test_parse_object_uri_missing_bucket() {
        let err = parse_object_uri("s3:///data.parquet").unwrap_err();
        assert!(matches!(err, DataslipError::ConfigInvalid(_)));
    }

    #[test]
    fn test_object_compression_to_parquet() {
        assert!(matches!(
            ObjectCompression::Zstd.to_parquet(),
            Compression::ZSTD(_)
        ));
        assert!(matches!(
            ObjectCompression::Snappy.to_parquet(),
            Compression::SNAPPY
        ));
        assert!(matches!(
            ObjectCompression::None.to_parquet(),
            Compression::UNCOMPRESSED
        ));
    }
}
