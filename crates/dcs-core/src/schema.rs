use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Canonical cross-database type IR mapped to/from Apache Arrow types.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CanonicalType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Decimal128(u8, i8),
    Decimal256(u8, i8),
    DecimalString,
    Float32,
    Float64,
    Utf8,
    LargeUtf8,
    Binary,
    LargeBinary,
    Uuid,
    Date32,
    TimestampMicrosUtc,
    TimestampNanosUtc,
    Time64Micros,
    Boolean,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalColumn {
    pub name: String,
    pub data_type: CanonicalType,
    pub nullable: bool,
    pub is_primary_key: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalSchema {
    pub columns: Vec<CanonicalColumn>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemaEvolutionPolicy {
    Strict,
    IgnoreExtraSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnboundedNumericMode {
    Fail,
    DecimalString,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NaiveTimestampMode {
    Reject,
    AssumeUtc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DowncastPolicy {
    Fail,
    OptInTruncate,
}

impl CanonicalSchema {
    /// Deterministic SHA-256 hex digest over sorted canonical columns.
    pub fn schema_hash(&self) -> String {
        let mut sorted = self.columns.clone();
        sorted.sort_by(|a, b| a.name.cmp(&b.name));
        let payload = serde_json::to_vec(&sorted).expect("CanonicalColumn is JSON-serializable");
        let digest = Sha256::digest(payload);
        hex::encode(digest)
    }

    pub fn primary_key_columns(&self) -> Vec<&CanonicalColumn> {
        self.columns.iter().filter(|c| c.is_primary_key).collect()
    }
}

/// Computes a deterministic SHA-256 hash over both the resolved schema and
/// run-affecting contract parameters (filters, transforms, backfill, write mode).
pub fn job_contract_hash(
    schema: &CanonicalSchema,
    contract_params_json: &serde_json::Value,
) -> String {
    let mut sorted = schema.columns.clone();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    let combined = serde_json::json!({
        "columns": sorted,
        "contract": contract_params_json,
    });
    let payload = serde_json::to_vec(&combined).expect("contract hash input is JSON-serializable");
    hex::encode(Sha256::digest(payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, data_type: CanonicalType, nullable: bool, pk: bool) -> CanonicalColumn {
        CanonicalColumn {
            name: name.to_string(),
            data_type,
            nullable,
            is_primary_key: pk,
        }
    }

    #[test]
    fn test_schema_hash_is_order_independent() {
        let a = CanonicalSchema {
            columns: vec![
                col("order_id", CanonicalType::Int64, false, true),
                col("amount", CanonicalType::Decimal128(18, 2), false, false),
            ],
        };
        let b = CanonicalSchema {
            columns: vec![
                col("amount", CanonicalType::Decimal128(18, 2), false, false),
                col("order_id", CanonicalType::Int64, false, true),
            ],
        };
        let ha = a.schema_hash();
        let hb = b.schema_hash();
        assert_eq!(ha, hb);
        assert_eq!(ha.len(), 64);
    }

    #[test]
    fn test_schema_hash_detects_type_nullability_and_pk_changes() {
        let base = CanonicalSchema {
            columns: vec![col(
                "amount",
                CanonicalType::Decimal128(18, 2),
                false,
                false,
            )],
        };
        let diff_type = CanonicalSchema {
            columns: vec![col(
                "amount",
                CanonicalType::Decimal256(38, 10),
                false,
                false,
            )],
        };
        let diff_null = CanonicalSchema {
            columns: vec![col("amount", CanonicalType::Decimal128(18, 2), true, false)],
        };
        let diff_pk = CanonicalSchema {
            columns: vec![col("amount", CanonicalType::Decimal128(18, 2), false, true)],
        };
        assert_ne!(base.schema_hash(), diff_type.schema_hash());
        assert_ne!(base.schema_hash(), diff_null.schema_hash());
        assert_ne!(base.schema_hash(), diff_pk.schema_hash());
    }

    #[test]
    fn test_primary_key_columns_returns_pk_subset() {
        let s = CanonicalSchema {
            columns: vec![
                col("tenant_id", CanonicalType::Int64, false, true),
                col("order_id", CanonicalType::Int64, false, true),
                col("status", CanonicalType::Utf8, true, false),
            ],
        };
        let pks: Vec<&str> = s
            .primary_key_columns()
            .into_iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(pks, vec!["tenant_id", "order_id"]);
    }

    #[test]
    fn test_job_contract_hash_changes_on_filter_change() {
        let s = CanonicalSchema {
            columns: vec![col("id", CanonicalType::Int64, false, true)],
        };
        let h1 = job_contract_hash(&s, &serde_json::json!({ "filter": "active=true" }));
        let h2 = job_contract_hash(&s, &serde_json::json!({ "filter": "active=false" }));
        assert_ne!(h1, h2);
    }
}
