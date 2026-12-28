use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::StreamExt;
use mssql::{Client, Config, QueryItem, Row};
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef,
    TargetContext, TransactionLevel, WatermarkColumn, WatermarkValue, WriteMode, WriteStats,
};

/// MSSQL connector backed by the `mssql` crate.
///
/// Accepts a connection URL such as `mssql://user:password@host:1433/database`.
pub struct MssqlConnector {
    id: String,
    uri: String,
    quoter: MssqlQuoter,
    caps: ConnectorCapabilities,
}

struct MssqlQuoter;

impl DialectQuoter for MssqlQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        format!("[{}]", ident.replace(']', "]]"))
    }

    fn placeholder(&self, _index: usize) -> String {
        "@p".to_string()
    }
}

impl MssqlConnector {
    pub fn new(id: impl Into<String>, url: impl Into<String>) -> Self {
        let url = url.into();
        Self {
            id: id.into(),
            uri: url.clone(),
            quoter: MssqlQuoter,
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

    /// Build an ADO-style connection string from the MSSQL URL and parse it into `mssql::Config`.
    fn build_ado_string(&self) -> Result<String, DataslipError> {
        let url_str = &self.uri;
        let url = url_str.strip_prefix("mssql://").ok_or_else(|| {
            DataslipError::ConfigInvalid(format!(
                "invalid MSSQL URL (expected mssql:// scheme): {url_str}"
            ))
        })?;

        // Split off the database name (path after host:port)
        let (host_part, db_name) = match url.split_once('/') {
            Some((h, d)) => (h, Some(d)),
            None => (url, None),
        };

        // Split user:pass@host:port
        let (auth_part, host_port) = match host_part.split_once('@') {
            Some((a, h)) => (Some(a), h),
            None => (None, host_part),
        };

        let (user, password) = match auth_part {
            Some(a) => match a.split_once(':') {
                Some((u, p)) => (Some(u.to_string()), Some(p.to_string())),
                None => (Some(a.to_string()), None),
            },
            None => (None, None),
        };

        let (host, port) = match host_port.split_once(':') {
            Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(1433)),
            None => (host_port.to_string(), 1433),
        };

        let mut parts: Vec<String> = Vec::new();
        parts.push(format!("server=tcp:{host},{port}"));
        if let Some(db) = &db_name {
            parts.push(format!("database={db}"));
        }
        if let Some(u) = &user {
            parts.push(format!("user id={u}"));
        }
        if let Some(p) = &password {
            parts.push(format!("password={p}"));
        }
        parts.push("TrustServerCertificate=true".to_string());

        Ok(parts.join(";"))
    }

    async fn connect(&self) -> Result<Client<Compat<tokio::net::TcpStream>>, DataslipError> {
        let ado = self.build_ado_string()?;
        let config = Config::from_ado_string(&ado)
            .map_err(|e| DataslipError::ConfigInvalid(format!("invalid MSSQL config: {e}")))?;
        let addr = config.get_addr();
        let tcp = tokio::net::TcpStream::connect(addr)
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("mssql tcp connect: {e}")))?;
        tcp.set_nodelay(true)
            .map_err(|e| DataslipError::TransientNetwork(format!("mssql set nodelay: {e}")))?;
        let client = Client::connect(config, tcp.compat())
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("mssql connect: {e}")))?;
        Ok(client)
    }

    /// Map an MSSQL column type string to a CanonicalType.
    fn map_mssql_type(decl: &str) -> CanonicalType {
        let u = decl.to_ascii_uppercase();
        if u.contains("BIGINT") {
            CanonicalType::Int64
        } else if u.contains("INT") {
            CanonicalType::Int32
        } else if u.contains("DECIMAL") || u.contains("NUMERIC") {
            CanonicalType::Decimal128(38, 10)
        } else if u.contains("FLOAT") || u.contains("DOUBLE") || u.contains("REAL") {
            CanonicalType::Float64
        } else if u.contains("BIT") {
            CanonicalType::Boolean
        } else if u.contains("DATE")
            || u.contains("DATETIME")
            || u.contains("TIMESTAMP")
            || u.contains("TIME")
            || u.contains("SMALLDATETIME")
        {
            CanonicalType::TimestampMicrosUtc
        } else if u.contains("CHAR")
            || u.contains("TEXT")
            || u.contains("VARCHAR")
            || u.contains("NVARCHAR")
            || u.contains("NTEXT")
            || u.contains("UNIQUEIDENTIFIER")
        {
            CanonicalType::Utf8
        } else if u.contains("BINARY") || u.contains("VARBINARY") || u.contains("IMAGE") {
            CanonicalType::Binary
        } else {
            CanonicalType::Utf8
        }
    }

    /// Map a CanonicalType to an MSSQL DDL type string.
    fn mssql_ddl_type(t: &CanonicalType) -> &'static str {
        match t {
            CanonicalType::Int8 => "TINYINT",
            CanonicalType::Int16 => "SMALLINT",
            CanonicalType::Int32 | CanonicalType::UInt8 | CanonicalType::UInt16 => "INT",
            CanonicalType::Int64 | CanonicalType::UInt32 | CanonicalType::UInt64 => "BIGINT",
            CanonicalType::Float32 => "FLOAT",
            CanonicalType::Float64 => "FLOAT",
            CanonicalType::Decimal128(_, _) | CanonicalType::Decimal256(_, _) => "DECIMAL(38,10)",
            CanonicalType::DecimalString => "VARCHAR(255)",
            CanonicalType::Boolean => "BIT",
            CanonicalType::Utf8 | CanonicalType::LargeUtf8 | CanonicalType::Json => "NVARCHAR(MAX)",
            CanonicalType::Binary | CanonicalType::LargeBinary | CanonicalType::Uuid => {
                "VARBINARY(MAX)"
            }
            CanonicalType::Date32 => "DATE",
            CanonicalType::TimestampMicrosUtc | CanonicalType::TimestampNanosUtc => "DATETIME2(7)",
            CanonicalType::Time64Micros => "TIME(7)",
        }
    }
}

#[async_trait]
impl Connector for MssqlConnector {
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
        let mut client = self.connect().await?;
        client
            .execute("SELECT 1", &[])
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("mssql health check: {e}")))?;
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let mut client = self.connect().await?;
        let schema = table.schema.as_deref().unwrap_or("dbo");
        let qname = self.quoter.quote_ident(&table.name);
        let qschema = self.quoter.quote_ident(schema);
        let sql = format!(
            "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = {qschema} AND TABLE_NAME = {qname} \
             ORDER BY ORDINAL_POSITION"
        );
        let mut stream = client
            .query(&sql, &[])
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        let mut columns = Vec::new();
        while let Some(item) = stream.next().await {
            match item {
                Ok(QueryItem::Row(row)) => {
                    let col_name: Option<&str> = row.get(0);
                    let data_type: Option<&str> = row.get(1);
                    if let (Some(name), Some(dt)) = (col_name, data_type) {
                        columns.push(CanonicalColumn {
                            name: name.to_string(),
                            data_type: Self::map_mssql_type(dt),
                            nullable: true,
                            is_primary_key: false,
                        });
                    }
                }
                Ok(QueryItem::Metadata(_)) => {}
                Ok(_) => {}
                Err(e) => {
                    return Err(DataslipError::TransientNetwork(e.to_string()));
                }
            }
        }
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for MssqlConnector {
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
        let connector = MssqlConnector::new("source", self.uri.clone());
        let table = req.table.name.clone();
        let schema = req
            .table
            .schema
            .clone()
            .unwrap_or_else(|| "dbo".to_string());
        let columns = req.columns.clone();
        let batch_rows = req.batch_target_rows.max(1);
        let row_limit = req.row_limit;
        let offset = req.offset;
        let filters = req.filters.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            let mut client = match connector.connect().await {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx.blocking_send(Err(e));
                    return;
                }
            };

            let qtable = connector.quoter.quote_ident(&table);
            let qschema = connector.quoter.quote_ident(&schema);
            let col_list = if columns.is_empty() {
                "*".to_string()
            } else {
                columns
                    .iter()
                    .map(|c| connector.quoter.quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let mut sql = format!("SELECT {col_list} FROM {qschema}.{qtable}");
            if !filters.is_empty() {
                let conditions: String = filters
                    .iter()
                    .map(|f| {
                        let qcol = connector.quoter.quote_ident(&f.column);
                        let val = match &f.value {
                            Some(v) => format!("N'{}'", v.to_string().replace('\'', "''")),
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
            sql.push_str(&format!(
                " OFFSET {offset} ROWS FETCH NEXT {batch_rows} ROWS ONLY"
            ));

            let mut stream = match client.query(&sql, &[]).await {
                Ok(s) => s.into_row_stream(),
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataslipError::TransientNetwork(format!(
                        "mssql query: {e}"
                    ))));
                    return;
                }
            };

            let mut emitted = 0u64;
            while let Some(item) = stream.next().await {
                if cancel.is_cancelled() {
                    let _ = tx.blocking_send(Err(DataslipError::Io("mssql read cancelled".into())));
                    return;
                }
                let row = match item {
                    Ok(r) => r,
                    Err(e) => {
                        let _ =
                            tx.blocking_send(Err(DataslipError::TransientNetwork(e.to_string())));
                        return;
                    }
                };
                let batch = match row_to_batch(&row, &columns) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(e));
                        return;
                    }
                };
                emitted += 1;
                if tx.blocking_send(Ok(batch)).is_err() {
                    return;
                }
                if row_limit.is_some_and(|l| emitted >= l) {
                    break;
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
            "MSSQL watermark extraction arrives in Milestone 3".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for MssqlConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        let mut client = self.connect().await?;
        let qname = self.quoter.quote_ident(&req.table.name);
        let qschema = self
            .quoter
            .quote_ident(req.table.schema.as_deref().unwrap_or("dbo"));

        if req.create_if_missing {
            let col_defs: String = req
                .schema
                .columns
                .iter()
                .map(|c| {
                    let qc = self.quoter.quote_ident(&c.name);
                    let ddl = Self::mssql_ddl_type(&c.data_type);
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
            let sql = format!("CREATE TABLE {qschema}.{qname} ({col_defs}{pk_clause})");
            client
                .execute(&sql, &[])
                .await
                .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
        }

        match req.write_mode {
            WriteMode::TruncateLoad => {
                client
                    .execute(&format!("TRUNCATE TABLE {qschema}.{qname}"), &[])
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
            }
            WriteMode::StagingSwap => {}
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
        let mut client = self.connect().await?;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        let qname = self.quoter.quote_ident(&ctx.table.name);
        let qschema = self
            .quoter
            .quote_ident(ctx.table.schema.as_deref().unwrap_or("dbo"));

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("mssql write cancelled".into()));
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
                            format!("N'{}'", a.value(r).replace('\'', "''"))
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
                            let s = col
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .map(|a| a.value(r).to_string())
                                .unwrap_or_default();
                            format!("N'{}'", s.replace('\'', "''"))
                        }
                    };
                    values.push(s);
                }
                let vals = values.join(", ");
                let row_sql = format!("({vals})");
                let sql = format!("INSERT INTO {qschema}.{qname} ({qcols}) VALUES {row_sql}");
                client
                    .execute(&sql, &[])
                    .await
                    .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
            }
            rows_written += batch.num_rows() as u64;
            bytes_written += batch.get_array_memory_size() as u64;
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
        let mut client = self.connect().await?;
        if let Some(ref stage) = ctx.staging_table_name {
            let qstage = self.quoter.quote_ident(stage);
            let qname = self.quoter.quote_ident(&ctx.table.name);
            let qschema = self
                .quoter
                .quote_ident(ctx.table.schema.as_deref().unwrap_or("dbo"));
            if _outcome == JobOutcome::Succeeded {
                if ctx.write_mode == WriteMode::Merge {
                    let sql =
                        format!("INSERT INTO {qschema}.{qname} SELECT * FROM {qschema}.{qstage}");
                    client
                        .execute(&sql, &[])
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                }
                let sql = format!("DROP TABLE IF EXISTS {qschema}.{qstage}");
                client
                    .execute(&sql, &[])
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
            } else {
                let sql = format!("DROP TABLE IF EXISTS {qschema}.{qstage}");
                let _ = client.execute(&sql, &[]).await;
            }
        }
        Ok(())
    }

    fn replaces_schema_on_truncate(&self) -> bool {
        true
    }

    fn is_untyped_file_sink(&self) -> bool {
        false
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
        let val: Option<&str> = row.get(i);
        builders[i].append_option(val);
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
    fn test_mssql_type_mapping() {
        assert_eq!(MssqlConnector::map_mssql_type("INT"), CanonicalType::Int32);
        assert_eq!(
            MssqlConnector::map_mssql_type("BIGINT"),
            CanonicalType::Int64
        );
        assert_eq!(
            MssqlConnector::map_mssql_type("NVARCHAR(255)"),
            CanonicalType::Utf8
        );
        assert_eq!(MssqlConnector::map_mssql_type("TEXT"), CanonicalType::Utf8);
        assert_eq!(
            MssqlConnector::map_mssql_type("FLOAT"),
            CanonicalType::Float64
        );
        assert_eq!(
            MssqlConnector::map_mssql_type("BIT"),
            CanonicalType::Boolean
        );
    }

    #[test]
    fn test_mssql_ddl_type() {
        assert_eq!(
            MssqlConnector::mssql_ddl_type(&CanonicalType::Int64),
            "BIGINT"
        );
        assert_eq!(
            MssqlConnector::mssql_ddl_type(&CanonicalType::Utf8),
            "NVARCHAR(MAX)"
        );
        assert_eq!(
            MssqlConnector::mssql_ddl_type(&CanonicalType::Float64),
            "FLOAT"
        );
    }
}
