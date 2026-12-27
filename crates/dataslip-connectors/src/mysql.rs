use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::StreamExt;
use mysql_async::prelude::*;
use mysql_async::{Conn, Row};
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef,
    TargetContext, TransactionLevel, WatermarkColumn, WatermarkValue, WriteMode, WriteStats,
};

/// MySQL connector backed by `mysql_async` (Tokio-based async MySQL client).
///
/// Accepts a MySQL connection URL such as `mysql://user:pass@host:3306/dbname`.
pub struct MySqlConnector {
    id: String,
    url: String,
    quoter: MySqlQuoter,
    caps: ConnectorCapabilities,
}

struct MySqlQuoter;

impl DialectQuoter for MySqlQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        format!("`{}`", ident.replace('`', "``"))
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }
}

impl MySqlConnector {
    pub fn new(id: impl Into<String>, url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            id: id.into(),
            url,
            quoter: MySqlQuoter,
            caps: ConnectorCapabilities {
                bulk_read: true,
                bulk_write: true,
                streaming_read: true,
                arrow_native_wire: false,
                durable_time_travel: false,
                persistent_staging: true,
                transactions: TransactionLevel::AtomicTableSwap,
                supported_write_modes: vec![
                    WriteMode::Append,
                    WriteMode::Upsert,
                    WriteMode::Merge,
                    WriteMode::TruncateLoad,
                    WriteMode::StagingSwap,
                ],
                supported_schema_policies: vec![
                    SchemaEvolutionPolicy::Strict,
                    SchemaEvolutionPolicy::IgnoreExtraSource,
                ],
                range_partitioning: true,
                row_count_verification: true,
                max_recommended_parallelism: 8,
            },
        }
    }

    async fn connect(&self) -> Result<Conn, DataslipError> {
        let opts = mysql_async::Opts::from_url(&self.url)
            .map_err(|e| DataslipError::ConfigInvalid(format!("invalid MySQL URL: {e}")))?;
        let conn = Conn::new(opts)
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("mysql connect: {e}")))?;
        Ok(conn)
    }

    /// Map a MySQL column type string to a CanonicalType.
    fn map_mysql_type(decl: &str) -> CanonicalType {
        let u = decl.to_ascii_uppercase();
        if u.contains("TINYINT") {
            if u.contains("(1)") {
                CanonicalType::Boolean
            } else {
                CanonicalType::Int8
            }
        } else if u.contains("BIGINT") {
            CanonicalType::Int64
        } else if u.contains("INT") {
            CanonicalType::Int32
        } else if u.contains("DECIMAL") || u.contains("NUMERIC") {
            CanonicalType::Decimal128(38, 10)
        } else if u.contains("FLOAT") || u.contains("DOUBLE") || u.contains("REAL") {
            CanonicalType::Float64
        } else if u.contains("BLOB") || u.contains("BINARY") {
            CanonicalType::Binary
        } else if u.contains("BOOL") || u.contains("BOOLEAN") {
            CanonicalType::Boolean
        } else if u.contains("DATE") || u.contains("DATETIME") || u.contains("TIMESTAMP") {
            CanonicalType::TimestampMicrosUtc
        } else {
            CanonicalType::Utf8
        }
    }

    /// Map a CanonicalType to a MySQL DDL type string.
    fn mysql_ddl_type(t: &CanonicalType) -> &'static str {
        match t {
            CanonicalType::Int8 => "TINYINT",
            CanonicalType::Int16 => "SMALLINT",
            CanonicalType::Int32 | CanonicalType::UInt8 | CanonicalType::UInt16 => "INT",
            CanonicalType::Int64 | CanonicalType::UInt32 | CanonicalType::UInt64 => "BIGINT",
            CanonicalType::Float32 => "FLOAT",
            CanonicalType::Float64 => "DOUBLE",
            CanonicalType::Decimal128(_, _) | CanonicalType::Decimal256(_, _) => "DECIMAL(38,10)",
            CanonicalType::DecimalString => "VARCHAR(255)",
            CanonicalType::Boolean => "TINYINT(1)",
            CanonicalType::Utf8 | CanonicalType::LargeUtf8 | CanonicalType::Json => "TEXT",
            CanonicalType::Binary | CanonicalType::LargeBinary | CanonicalType::Uuid => "BLOB",
            CanonicalType::Date32 => "DATE",
            CanonicalType::TimestampMicrosUtc | CanonicalType::TimestampNanosUtc => "DATETIME(6)",
            CanonicalType::Time64Micros => "TIME(6)",
        }
    }
}

#[async_trait]
impl Connector for MySqlConnector {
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
        let mut conn = self.connect().await?;
        conn.ping()
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("mysql health check: {e}")))?;
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let mut conn = self.connect().await?;
        let schema_name = table.schema.as_deref().unwrap_or("public");
        let qname = self.quoter.quote_ident(&table.name);
        let qschema = self.quoter.quote_ident(schema_name);
        let sql = format!(
            "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = {qschema} AND TABLE_NAME = {qname} \
             ORDER BY ORDINAL_POSITION"
        );
        let mut rows = conn
            .exec_iter(sql, ())
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        let mut columns = Vec::new();
        while let Ok(Some(row)) = rows.next().await {
            let col_name: String = row.get(0).unwrap_or_default();
            let data_type: String = row.get(1).unwrap_or_default();
            columns.push(CanonicalColumn {
                name: col_name,
                data_type: Self::map_mysql_type(&data_type),
                nullable: true,
                is_primary_key: false,
            });
        }
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for MySqlConnector {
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
        let schema = req
            .table
            .schema
            .clone()
            .unwrap_or_else(|| "public".to_string());
        let columns = req.columns.clone();
        let batch_rows = req.batch_target_rows.max(1);
        let row_limit = req.row_limit;
        let offset = req.offset;
        let filters = req.filters.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Handle::current();
            let res = rt.block_on(async {
                let opts = mysql_async::Opts::from_url(&url)
                    .map_err(|e| DataslipError::ConfigInvalid(format!("invalid MySQL URL: {e}")))?;
                let mut conn = Conn::new(opts)
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(format!("mysql connect: {e}")))?;

                let qtable = format!("`{table}`");
                let qschema = format!("`{schema}`");
                let col_list = if columns.is_empty() {
                    "*".to_string()
                } else {
                    columns
                        .iter()
                        .map(|c| format!("`{c}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                let mut sql = format!("SELECT {col_list} FROM {qschema}.{qtable}");
                if !filters.is_empty() {
                    let conditions: String = filters
                        .iter()
                        .map(|f| {
                            let qcol = format!("`{}`", f.column);
                            let val = match &f.value {
                                Some(v) => format!("'{}'", v),
                                None => "NULL".to_string(),
                            };
                            match f.op {
                                dataslip_core::FilterOp::Eq => format!("{qcol} = {val}"),
                                dataslip_core::FilterOp::Ne => format!("{qcol} <> {val}"),
                                dataslip_core::FilterOp::Lt => format!("{qcol} < {val}"),
                                dataslip_core::FilterOp::Lte => format!("{qcol} <= {val}"),
                                dataslip_core::FilterOp::Gt => format!("{qcol} > {val}"),
                                dataslip_core::FilterOp::Gte => format!("{qcol} >= {val}"),
                                dataslip_core::FilterOp::In => format!("{qcol} IN ({val})"),
                                dataslip_core::FilterOp::IsNull => format!("{qcol} IS NULL"),
                                dataslip_core::FilterOp::IsNotNull => {
                                    format!("{qcol} IS NOT NULL")
                                }
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    sql.push_str(&format!(" WHERE {conditions}"));
                }
                sql.push_str(&format!(" LIMIT {}", batch_rows));
                if offset > 0 {
                    sql.push_str(&format!(" OFFSET {}", offset));
                }

                let mut stream = conn
                    .exec_iter(sql, ())
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(format!("mysql query: {e}")))?;

                let mut emitted = 0u64;
                while let Ok(Some(result)) = stream.next().await {
                    if cancel.is_cancelled() {
                        return Err(DataslipError::Io("mysql read cancelled".into()));
                    }
                    let batch = row_to_batch(&result, &columns)?;
                    emitted += 1;
                    if tx.blocking_send(Ok(batch)).is_err() {
                        return Ok(());
                    }
                    if row_limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
                Ok(())
            });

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
        _columns: &[WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        Err(DataslipError::CapabilityUnsupported(
            "MySQL watermark extraction arrives in Milestone 3".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for MySqlConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        let mut conn = self.connect().await?;
        let qname = self.quoter.quote_ident(&req.table.name);
        let qschema = self
            .quoter
            .quote_ident(req.table.schema.as_deref().unwrap_or("public"));

        // Create table if missing
        if req.create_if_missing {
            let col_defs: String = req
                .schema
                .columns
                .iter()
                .map(|c| {
                    let qc = self.quoter.quote_ident(&c.name);
                    let ddl = Self::mysql_ddl_type(&c.data_type);
                    let null = if c.nullable { "NULL" } else { "NOT NULL" };
                    format!("{qc} {ddl} {null}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            let pk_clause = if !req.primary_key.is_empty() {
                let pks: String = req
                    .primary_key
                    .iter()
                    .map(|p| self.quoter.quote_ident(p))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(", PRIMARY KEY ({pks})")
            } else {
                String::new()
            };
            let sql =
                format!("CREATE TABLE IF NOT EXISTS {qschema}.{qname} ({col_defs}{pk_clause})");
            conn.exec_drop(sql, ())
                .await
                .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
        }

        match req.write_mode {
            WriteMode::TruncateLoad => {
                conn.exec_drop(format!("TRUNCATE TABLE {qschema}.{qname}"), ())
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
            }
            WriteMode::StagingSwap => {
                // Staging table handling done in finalize_target
            }
            _ => {}
        }

        Ok(TargetContext {
            table: req.table.clone(),
            staging_table_name: req.staging_table_name.clone(),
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
        let mut conn = self.connect().await?;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        // Begin transaction for Upsert/Merge/StagingSwap
        let in_tx = matches!(
            ctx.write_mode,
            WriteMode::Upsert | WriteMode::Merge | WriteMode::StagingSwap
        );
        if in_tx {
            conn.exec_drop("START TRANSACTION", ())
                .await
                .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        }

        let qname = self.quoter.quote_ident(&ctx.table.name);
        let qschema = self
            .quoter
            .quote_ident(ctx.table.schema.as_deref().unwrap_or("public"));

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                if in_tx {
                    let _ = conn.exec_drop("ROLLBACK", ()).await;
                }
                return Err(DataslipError::Io("mysql write cancelled".into()));
            }
            let batch = item?;
            let schema = batch.schema();
            let col_names: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| f.name().to_string())
                .collect();
            let qcols: String = col_names
                .iter()
                .map(|c| self.quoter.quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let placeholders: String = (0..batch.num_columns())
                .map(|_| "?".to_string())
                .collect::<Vec<_>>()
                .join(", ");

            let sql = if matches!(ctx.write_mode, WriteMode::Upsert | WriteMode::Merge) {
                let updates: Vec<String> = col_names
                    .iter()
                    .filter(|c| !ctx.primary_key.contains(*c))
                    .map(|c| {
                        let qc = self.quoter.quote_ident(c);
                        format!("{qc} = VALUES({qc})")
                    })
                    .collect();
                if updates.is_empty() {
                    format!(
                        "INSERT INTO {qschema}.{qname} ({qcols}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {qcols}"
                    )
                } else {
                    format!(
                        "INSERT INTO {qschema}.{qname} ({qcols}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {}",
                        updates.join(", ")
                    )
                }
            } else {
                format!("INSERT INTO {qschema}.{qname} ({qcols}) VALUES ({placeholders})")
            };

            for r in 0..batch.num_rows() {
                let mut values: Vec<String> = Vec::with_capacity(batch.num_columns());
                for c in 0..batch.num_columns() {
                    let col = batch.column(c);
                    if col.is_null(r) {
                        values.push("NULL".to_string());
                        continue;
                    }
                    let s = match col.data_type() {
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
                        arrow_schema::DataType::Int16 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Int16Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Float64 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Float64Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Float32 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Float32Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Utf8 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .unwrap();
                            let v = a.value(r);
                            format!("'{}'", v.replace('\'', "''"))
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
                        _ => {
                            let s = crate::csv_file::format_arrow_cell(col.as_ref(), r)?;
                            format!("'{}'", s.replace('\'', "''"))
                        }
                    };
                    values.push(s);
                }
                let vals = values.join(", ");
                let row_sql = format!("({vals})");
                conn.exec_drop(sql.replace(&placeholders, &row_sql), ())
                    .await
                    .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
            }
            rows_written += batch.num_rows() as u64;
            bytes_written += batch.get_array_memory_size() as u64;
        }

        if in_tx {
            conn.exec_drop("COMMIT", ())
                .await
                .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        }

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
        let mut conn = self.connect().await?;
        if let Some(ref stage) = ctx.staging_table_name {
            let qstage = self.quoter.quote_ident(stage);
            let qname = self.quoter.quote_ident(&ctx.table.name);
            let qschema = self
                .quoter
                .quote_ident(ctx.table.schema.as_deref().unwrap_or("public"));
            if _outcome == JobOutcome::Succeeded {
                if ctx.write_mode == WriteMode::Merge {
                    let sql =
                        format!("INSERT INTO {qschema}.{qname} SELECT * FROM {qschema}.{qstage}");
                    conn.exec_drop(sql, ())
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                }
                let sql = format!("DROP TABLE IF EXISTS {qschema}.{qstage}");
                conn.exec_drop(sql, ())
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
            } else {
                let sql = format!("DROP TABLE IF EXISTS {qschema}.{qstage}");
                let _ = conn.exec_drop(sql, ()).await;
            }
        }
        Ok(())
    }
}

fn row_to_batch(row: &Row, columns: &[String]) -> Result<RecordBatch, DataslipError> {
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
        let _ = c;
        let val: Option<String> = row.get(i).unwrap_or(None);
        builders[i].append_option(val.as_deref());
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
    fn test_mysql_type_mapping() {
        assert_eq!(MySqlConnector::map_mysql_type("INT"), CanonicalType::Int32);
        assert_eq!(
            MySqlConnector::map_mysql_type("BIGINT"),
            CanonicalType::Int64
        );
        assert_eq!(
            MySqlConnector::map_mysql_type("VARCHAR(255)"),
            CanonicalType::Utf8
        );
        assert_eq!(MySqlConnector::map_mysql_type("TEXT"), CanonicalType::Utf8);
        assert_eq!(
            MySqlConnector::map_mysql_type("DOUBLE"),
            CanonicalType::Float64
        );
        assert_eq!(
            MySqlConnector::map_mysql_type("TINYINT(1)"),
            CanonicalType::Boolean
        );
    }

    #[test]
    fn test_mysql_ddl_type() {
        assert_eq!(
            MySqlConnector::mysql_ddl_type(&CanonicalType::Int64),
            "BIGINT"
        );
        assert_eq!(MySqlConnector::mysql_ddl_type(&CanonicalType::Utf8), "TEXT");
        assert_eq!(
            MySqlConnector::mysql_ddl_type(&CanonicalType::Float64),
            "DOUBLE"
        );
    }
}
