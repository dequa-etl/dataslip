use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::StreamExt;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef,
    TargetContext, TransactionLevel, WatermarkColumn, WatermarkValue, WriteMode, WriteStats,
};

/// Redis connector backed by the `redis` crate.
///
/// Accepts a Redis connection URL such as `redis://user:password@host:6379/0`.
///
/// Keys are stored as string keys with string values. The connector treats
/// Redis as a key-value store where each key maps to a string value.
pub struct RedisConnector {
    id: String,
    url: String,
    quoter: RedisQuoter,
    caps: ConnectorCapabilities,
}

struct RedisQuoter;

impl DialectQuoter for RedisQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        ident.to_string()
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }
}

impl RedisConnector {
    pub fn new(id: impl Into<String>, url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            id: id.into(),
            url,
            quoter: RedisQuoter,
            caps: ConnectorCapabilities {
                bulk_read: true,
                bulk_write: true,
                streaming_read: true,
                arrow_native_wire: false,
                durable_time_travel: false,
                persistent_staging: false,
                transactions: TransactionLevel::None,
                supported_write_modes: vec![
                    WriteMode::Append,
                    WriteMode::TruncateLoad,
                    WriteMode::Merge,
                ],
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

    async fn get_connection(&self) -> Result<ConnectionManager, DataslipError> {
        let client = redis::Client::open(self.url.as_str())
            .map_err(|e| DataslipError::ConfigInvalid(format!("invalid Redis URL: {e}")))?;
        let manager = client
            .get_connection_manager_lazy(redis::aio::ConnectionManagerConfig::new())
            .map_err(|e| DataslipError::TransientNetwork(format!("redis connect: {e}")))?;
        Ok(manager)
    }
}

#[async_trait]
impl Connector for RedisConnector {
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
        let mut conn = self.get_connection().await?;
        let _: String = conn
            .ping()
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("redis health check: {e}")))?;
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let _conn = self.get_connection().await?;
        let _key = &table.name;

        // All Redis key types map to Utf8 for this key-value connector.
        Ok(CanonicalSchema {
            columns: vec![
                CanonicalColumn {
                    name: "key".to_string(),
                    data_type: CanonicalType::Utf8,
                    nullable: false,
                    is_primary_key: true,
                },
                CanonicalColumn {
                    name: "value".to_string(),
                    data_type: CanonicalType::Utf8,
                    nullable: true,
                    is_primary_key: false,
                },
            ],
        })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for RedisConnector {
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
        let url = self.url.clone();
        let table = req.table.name.clone();
        let columns = req.columns.clone();
        let row_limit = req.row_limit;
        let offset = req.offset;
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            let conn = match redis::Client::open(url.as_str()) {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataslipError::ConfigInvalid(format!(
                        "invalid Redis URL: {e}"
                    ))));
                    return;
                }
            };
            let mut manager = match conn
                .get_connection_manager_lazy(redis::aio::ConnectionManagerConfig::new())
            {
                Ok(m) => m,
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataslipError::TransientNetwork(format!(
                        "redis connect: {e}"
                    ))));
                    return;
                }
            };

            // For Redis source, we scan keys matching the table name as a pattern
            let pattern = format!("{}*", table);
            let keys: Vec<String> = match manager.keys(pattern).await {
                Ok(k) => k,
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataslipError::TransientNetwork(format!(
                        "redis keys: {e}"
                    ))));
                    return;
                }
            };

            // Apply offset
            let keys: Vec<String> = keys.into_iter().skip(offset as usize).collect();

            // Apply row limit
            let keys: Vec<String> = if let Some(limit) = row_limit {
                keys.into_iter().take(limit as usize).collect()
            } else {
                keys
            };

            let mut emitted = 0u64;
            for key in keys {
                if cancel.is_cancelled() {
                    let _ = tx.blocking_send(Err(DataslipError::Io("redis read cancelled".into())));
                    return;
                }

                let value: Option<String> = manager.get(&key).await.ok();
                if let Some(v) = value {
                    match key_value_to_batch(&key, &v, &columns) {
                        Ok(batch) => {
                            emitted += 1;
                            if tx.blocking_send(Ok(batch)).is_err() {
                                return;
                            }
                            if row_limit.is_some_and(|l| emitted >= l) {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.blocking_send(Err(e));
                            return;
                        }
                    }
                }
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
        _columns: &[WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        Err(DataslipError::CapabilityUnsupported(
            "Redis watermark extraction arrives in Milestone 3".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for RedisConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        let mut conn = self.get_connection().await?;

        if req.write_mode == WriteMode::TruncateLoad {
            // For TruncateLoad, flush the database
            let _: () = conn
                .flushdb()
                .await
                .map_err(|e| DataslipError::TransientNetwork(format!("redis flushdb: {e}")))?;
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
        let mut conn = self.get_connection().await?;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("redis write cancelled".into()));
            }
            let batch = item?;
            let schema = batch.schema();
            let col_names: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| f.name().to_string())
                .collect();

            for r in 0..batch.num_rows() {
                let mut key: Option<String> = None;
                let mut value: Option<String> = None;

                for (c, col_name) in col_names.iter().enumerate() {
                    let col = batch.column(c);
                    if col.is_null(r) {
                        continue;
                    }
                    let s = match col.data_type() {
                        arrow_schema::DataType::Utf8 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Int64 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Int32 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Int32Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Boolean => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::BooleanArray>()
                                .unwrap();
                            if a.value(r) {
                                "1".to_string()
                            } else {
                                "0".to_string()
                            }
                        }
                        _ => col
                            .as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .map(|a| a.value(r).to_string())
                            .unwrap_or_default(),
                    };
                    match col_name.as_str() {
                        "key" => key = Some(s),
                        "value" => value = Some(s),
                        _ => {}
                    }
                }

                if let (Some(k), Some(v)) = (key, value) {
                    let _: () = conn.set(&k, &v).await.map_err(|e| {
                        DataslipError::DataConstraintViolation(format!("redis set: {e}"))
                    })?;
                    rows_written += 1;
                    bytes_written += k.len() as u64 + v.len() as u64;
                }
            }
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

    fn is_untyped_file_sink(&self) -> bool {
        false
    }
}

fn key_value_to_batch(
    key: &str,
    value: &str,
    columns: &[String],
) -> Result<RecordBatch, DataslipError> {
    let schema_fields: Vec<arrow_schema::Field> = columns
        .iter()
        .map(|c| arrow_schema::Field::new(c, arrow_schema::DataType::Utf8, true))
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(schema_fields));
    let mut builders: Vec<arrow_array::builder::StringBuilder> = columns
        .iter()
        .map(|_| arrow_array::builder::StringBuilder::with_capacity(1, 16))
        .collect();

    for (i, c) in columns.iter().enumerate() {
        match c.as_str() {
            "key" => builders[i].append_option(Some(key)),
            "value" => builders[i].append_option(Some(value)),
            _ => builders[i].append_null(),
        }
    }

    let arrays: Vec<Arc<dyn arrow_array::Array>> = builders
        .into_iter()
        .map(|mut b| Arc::new(b.finish()) as Arc<dyn arrow_array::Array>)
        .collect();
    let batch = arrow_array::RecordBatch::try_new(schema, arrays)
        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redis_connector_creation() {
        let conn = RedisConnector::new("test", "redis://localhost:6379/0");
        assert_eq!(conn.id(), "test");
        assert_eq!(conn.caps.supported_write_modes.len(), 3);
        assert!(conn.caps.supported_write_modes.contains(&WriteMode::Append));
        assert!(conn
            .caps
            .supported_write_modes
            .contains(&WriteMode::TruncateLoad));
        assert!(conn.caps.supported_write_modes.contains(&WriteMode::Merge));
    }

    #[test]
    fn test_key_value_to_batch() {
        let columns = vec!["key".to_string(), "value".to_string()];
        let batch = key_value_to_batch("my_key", "my_value", &columns).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 2);

        let key_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(key_col.value(0), "my_key");

        let val_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(val_col.value(0), "my_value");
    }
}
