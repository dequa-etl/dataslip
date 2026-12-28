//! Built-in Phase 1 connectors for `dataslip`:
//! - `sqlite`: production-supported native SQLite connector (`rusqlite`)
//! - `parquet_file`: production-supported local Apache Parquet connector
//! - `postgres`: native PostgreSQL connector (`tokio-postgres`)
//! - `object_store`: S3/GCS/Azure/OSS object storage connector (`object_store`)
//! - `mysql`: MySQL database connector (`mysql_async`)
//! - `redis`: Redis key-value store connector (`redis`)
//! - `snowflake`: Snowflake data warehouse connector (`snowflake-connector`)

pub mod csv_file;
pub mod json_file;
pub mod mssql;
pub mod mysql;
pub mod object_store;
pub mod parquet_file;
pub mod postgres;
pub mod redis;
pub mod rename_cast;
pub mod snowflake;
pub mod sqlite;

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use dataslip_core::{CanonicalColumn, CanonicalSchema, CanonicalType, DataslipError};

pub use csv_file::CsvConnector;
pub use json_file::NdjsonConnector;
pub use mssql::MssqlConnector;
pub use mysql::MySqlConnector;
pub use object_store::{ObjectCompression, ObjectFormat, ObjectStoreConnector};
pub use parquet_file::{ParquetCompression, ParquetConnector};
pub use postgres::PostgresConnector;
pub use redis::RedisConnector;
pub use rename_cast::{parse_cast_type, RenameCastSource};
pub use snowflake::SnowflakeConnector;
pub use sqlite::SqliteConnector;

/// Converts `CanonicalType` to an Arrow `DataType`.
pub fn canonical_to_arrow(t: &CanonicalType) -> DataType {
    match t {
        CanonicalType::Int8 => DataType::Int8,
        CanonicalType::Int16 => DataType::Int16,
        CanonicalType::Int32 => DataType::Int32,
        CanonicalType::Int64 => DataType::Int64,
        CanonicalType::UInt8 => DataType::UInt8,
        CanonicalType::UInt16 => DataType::UInt16,
        CanonicalType::UInt32 => DataType::UInt32,
        CanonicalType::UInt64 => DataType::UInt64,
        CanonicalType::Decimal128(p, s) => DataType::Decimal128(*p, *s),
        CanonicalType::Decimal256(p, s) => DataType::Decimal256(*p, *s),
        CanonicalType::DecimalString => DataType::Utf8,
        CanonicalType::Float32 => DataType::Float32,
        CanonicalType::Float64 => DataType::Float64,
        CanonicalType::Utf8 | CanonicalType::Json => DataType::Utf8,
        CanonicalType::LargeUtf8 => DataType::LargeUtf8,
        CanonicalType::Binary => DataType::Binary,
        CanonicalType::LargeBinary => DataType::LargeBinary,
        CanonicalType::Uuid => DataType::FixedSizeBinary(16),
        CanonicalType::Date32 => DataType::Date32,
        CanonicalType::TimestampMicrosUtc => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        CanonicalType::TimestampNanosUtc => {
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        }
        CanonicalType::Time64Micros => DataType::Time64(TimeUnit::Microsecond),
        CanonicalType::Boolean => DataType::Boolean,
    }
}

/// Converts an Arrow `DataType` to `CanonicalType`.
pub fn arrow_to_canonical(dt: &DataType) -> Result<CanonicalType, DataslipError> {
    match dt {
        DataType::Int8 => Ok(CanonicalType::Int8),
        DataType::Int16 => Ok(CanonicalType::Int16),
        DataType::Int32 => Ok(CanonicalType::Int32),
        DataType::Int64 => Ok(CanonicalType::Int64),
        DataType::UInt8 => Ok(CanonicalType::UInt8),
        DataType::UInt16 => Ok(CanonicalType::UInt16),
        DataType::UInt32 => Ok(CanonicalType::UInt32),
        DataType::UInt64 => Ok(CanonicalType::UInt64),
        DataType::Decimal128(p, s) => Ok(CanonicalType::Decimal128(*p, *s)),
        DataType::Decimal256(p, s) => Ok(CanonicalType::Decimal256(*p, *s)),
        DataType::Float32 => Ok(CanonicalType::Float32),
        DataType::Float64 => Ok(CanonicalType::Float64),
        DataType::Utf8 => Ok(CanonicalType::Utf8),
        DataType::LargeUtf8 => Ok(CanonicalType::LargeUtf8),
        DataType::Binary => Ok(CanonicalType::Binary),
        DataType::LargeBinary => Ok(CanonicalType::LargeBinary),
        DataType::FixedSizeBinary(16) => Ok(CanonicalType::Uuid),
        DataType::Date32 => Ok(CanonicalType::Date32),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(CanonicalType::TimestampMicrosUtc),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(CanonicalType::TimestampNanosUtc),
        DataType::Time64(TimeUnit::Microsecond) => Ok(CanonicalType::Time64Micros),
        DataType::Boolean => Ok(CanonicalType::Boolean),
        DataType::Dictionary(_, value) => arrow_to_canonical(value.as_ref()),
        other => Err(DataslipError::SchemaMismatch(format!(
            "unsupported Arrow data type '{other:?}'"
        ))),
    }
}

pub fn canonical_schema_to_arrow(schema: &CanonicalSchema) -> Arc<Schema> {
    let fields: Vec<Field> = schema
        .columns
        .iter()
        .map(|c| Field::new(&c.name, canonical_to_arrow(&c.data_type), c.nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

pub fn arrow_schema_to_canonical(schema: &Schema) -> Result<CanonicalSchema, DataslipError> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        columns.push(CanonicalColumn {
            name: f.name().clone(),
            data_type: arrow_to_canonical(f.data_type())?,
            nullable: f.is_nullable(),
            is_primary_key: false,
        });
    }
    Ok(CanonicalSchema { columns })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_arrow_to_canonical_unwraps_dictionary_types() {
        let dict_i32_utf8 =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let dict_i8_utf8 = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let dict_i16_i64 =
            DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Int64));

        assert_eq!(
            arrow_to_canonical(&dict_i32_utf8).unwrap(),
            CanonicalType::Utf8
        );
        assert_eq!(
            arrow_to_canonical(&dict_i8_utf8).unwrap(),
            CanonicalType::Utf8
        );
        assert_eq!(
            arrow_to_canonical(&dict_i16_i64).unwrap(),
            CanonicalType::Int64
        );
    }
}
