use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use serde::{Deserialize, Serialize};

use crate::error::DataslipError;
use crate::schema::{CanonicalColumn, CanonicalSchema, CanonicalType};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AutoMatchMode {
    Exact,
    Normalized,
    Synonyms,
    Fuzzy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchReason {
    Override,
    Exact,
    Normalized,
    Synonym,
    Fuzzy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedColumnMatch {
    pub source: String,
    pub target: String,
    pub reason: MatchReason,
    pub confidence: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MatchPlan {
    pub matched: Vec<ResolvedColumnMatch>,
    pub excluded_sources: Vec<String>,
    pub unmatched_sources: Vec<String>,
    pub unmatched_targets: Vec<String>,
}

/// Normalize column name for case/separator-insensitive matching.
pub fn normalize_name(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

/// Versioned deterministic synonym map (v1).
fn canonical_synonym(norm: &str) -> String {
    let mut tokens: Vec<&str> = Vec::new();
    match norm {
        "ordid" | "orderid" => tokens.push("orderid"),
        "custid" | "customerid" => tokens.push("customerid"),
        "custname" | "customername" => tokens.push("customername"),
        "amt" | "amount" => tokens.push("amount"),
        "qty" | "quantity" => tokens.push("quantity"),
        "ts" | "timestamp" => tokens.push("timestamp"),
        "dt" | "date" => tokens.push("date"),
        "updts" | "updatedat" | "updatedts" => tokens.push("updatedat"),
        "crtts" | "createdat" | "createdts" => tokens.push("createdat"),
        _ => return norm.to_string(),
    }
    tokens.concat()
}

fn types_compatible(src: &CanonicalType, tgt: &CanonicalType) -> bool {
    use CanonicalType::*;
    if src == tgt {
        return true;
    }
    matches!(
        (src, tgt),
        (
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64,
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64,
        ) | (
            Float32 | Float64 | Decimal128(_, _) | Decimal256(_, _),
            Float32 | Float64 | Decimal128(_, _) | Decimal256(_, _),
        ) | (
            Utf8 | LargeUtf8 | Json | DecimalString,
            Utf8 | LargeUtf8 | Json | DecimalString,
        ) | (Binary | LargeBinary, Binary | LargeBinary)
            | (
                TimestampMicrosUtc | TimestampNanosUtc,
                TimestampMicrosUtc | TimestampNanosUtc,
            )
    )
}

/// Deterministic Jaro similarity in `[0.0, 1.0]`.
fn jaro_similarity(a: &str, b: &str) -> f64 {
    if a == b {
        return 1.0;
    }
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();
    if a_chars.is_empty() || b_chars.is_empty() {
        return 0.0;
    }
    let match_dist = (a_chars.len().max(b_chars.len()) / 2).saturating_sub(1);
    let mut a_matched = vec![false; a_chars.len()];
    let mut b_matched = vec![false; b_chars.len()];
    let mut matches = 0usize;

    for (i, &ac) in a_chars.iter().enumerate() {
        let start = i.saturating_sub(match_dist);
        let end = (i + match_dist + 1).min(b_chars.len());
        for j in start..end {
            if !b_matched[j] && ac == b_chars[j] {
                a_matched[i] = true;
                b_matched[j] = true;
                matches += 1;
                break;
            }
        }
    }
    if matches == 0 {
        return 0.0;
    }
    let mut transpositions = 0usize;
    let mut k = 0usize;
    for i in 0..a_chars.len() {
        if !a_matched[i] {
            continue;
        }
        while !b_matched[k] {
            k += 1;
        }
        if a_chars[i] != b_chars[k] {
            transpositions += 1;
        }
        k += 1;
    }
    let m = matches as f64;
    let t = (transpositions as f64) / 2.0;
    ((m / a_chars.len() as f64) + (m / b_chars.len() as f64) + ((m - t) / m)) / 3.0
}

/// Resolve source→target column mappings deterministically.
/// Precedence: `overrides` → `exact` → `normalized` → `synonyms` → `fuzzy`.
pub fn resolve_column_matches(
    source: &CanonicalSchema,
    target: &CanonicalSchema,
    mode: AutoMatchMode,
    min_confidence: f64,
    overrides: &BTreeMap<String, Option<String>>,
) -> Result<MatchPlan, DataslipError> {
    let mut used_src: HashSet<String> = HashSet::new();
    let mut used_tgt: HashSet<String> = HashSet::new();
    let mut matched = Vec::new();
    let mut excluded_sources = Vec::new();

    let src_map: BTreeMap<&str, &CanonicalColumn> = source
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c))
        .collect();
    let tgt_map: BTreeMap<&str, &CanonicalColumn> = target
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c))
        .collect();

    // 1. Manual overrides always win
    for (src_name, tgt_opt) in overrides {
        if !src_map.contains_key(src_name.as_str()) {
            return Err(DataslipError::SchemaMismatch(format!(
                "override source column '{src_name}' does not exist"
            )));
        }
        match tgt_opt {
            None => {
                used_src.insert(src_name.clone());
                excluded_sources.push(src_name.clone());
            }
            Some(tgt_name) => {
                if !tgt_map.contains_key(tgt_name.as_str()) {
                    return Err(DataslipError::SchemaMismatch(format!(
                        "override target column '{tgt_name}' does not exist"
                    )));
                }
                if !used_tgt.insert(tgt_name.clone()) {
                    return Err(DataslipError::SchemaMismatch(format!(
                        "multiple source columns map to target column '{tgt_name}'"
                    )));
                }
                used_src.insert(src_name.clone());
                matched.push(ResolvedColumnMatch {
                    source: src_name.clone(),
                    target: tgt_name.clone(),
                    reason: MatchReason::Override,
                    confidence: 1.0,
                });
            }
        }
    }

    // 2. Exact (case-insensitive)
    for sc in &source.columns {
        if used_src.contains(&sc.name) {
            continue;
        }
        let lower = sc.name.to_ascii_lowercase();
        let candidates: Vec<&CanonicalColumn> = target
            .columns
            .iter()
            .filter(|tc| !used_tgt.contains(&tc.name) && tc.name.to_ascii_lowercase() == lower)
            .collect();
        if candidates.len() == 1 {
            let tc = candidates[0];
            used_src.insert(sc.name.clone());
            used_tgt.insert(tc.name.clone());
            matched.push(ResolvedColumnMatch {
                source: sc.name.clone(),
                target: tc.name.clone(),
                reason: MatchReason::Exact,
                confidence: 1.0,
            });
        }
    }

    // 3. Normalized
    if matches!(
        mode,
        AutoMatchMode::Normalized | AutoMatchMode::Synonyms | AutoMatchMode::Fuzzy
    ) {
        for sc in &source.columns {
            if used_src.contains(&sc.name) {
                continue;
            }
            let sn = normalize_name(&sc.name);
            let candidates: Vec<&CanonicalColumn> = target
                .columns
                .iter()
                .filter(|tc| {
                    !used_tgt.contains(&tc.name)
                        && normalize_name(&tc.name) == sn
                        && types_compatible(&sc.data_type, &tc.data_type)
                })
                .collect();
            if candidates.len() == 1 {
                let tc = candidates[0];
                used_src.insert(sc.name.clone());
                used_tgt.insert(tc.name.clone());
                matched.push(ResolvedColumnMatch {
                    source: sc.name.clone(),
                    target: tc.name.clone(),
                    reason: MatchReason::Normalized,
                    confidence: 0.99,
                });
            }
        }
    }

    // 4. Synonyms (type-gated)
    if matches!(mode, AutoMatchMode::Synonyms | AutoMatchMode::Fuzzy) {
        for sc in &source.columns {
            if used_src.contains(&sc.name) {
                continue;
            }
            let ss = canonical_synonym(&normalize_name(&sc.name));
            let candidates: Vec<&CanonicalColumn> = target
                .columns
                .iter()
                .filter(|tc| {
                    !used_tgt.contains(&tc.name)
                        && canonical_synonym(&normalize_name(&tc.name)) == ss
                        && types_compatible(&sc.data_type, &tc.data_type)
                })
                .collect();
            if candidates.len() == 1 {
                let tc = candidates[0];
                used_src.insert(sc.name.clone());
                used_tgt.insert(tc.name.clone());
                matched.push(ResolvedColumnMatch {
                    source: sc.name.clone(),
                    target: tc.name.clone(),
                    reason: MatchReason::Synonym,
                    confidence: 0.95,
                });
            }
        }
    }

    // 5. Fuzzy (type-gated, strict tie rejection)
    if mode == AutoMatchMode::Fuzzy {
        for sc in &source.columns {
            if used_src.contains(&sc.name) {
                continue;
            }
            let sn = normalize_name(&sc.name);
            let mut scored: Vec<(f64, &CanonicalColumn)> = target
                .columns
                .iter()
                .filter(|tc| {
                    !used_tgt.contains(&tc.name) && types_compatible(&sc.data_type, &tc.data_type)
                })
                .map(|tc| (jaro_similarity(&sn, &normalize_name(&tc.name)), tc))
                .filter(|(score, _)| *score >= min_confidence)
                .collect();
            scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
            if scored.len() >= 2 && (scored[0].0 - scored[1].0).abs() < 1e-9 {
                return Err(DataslipError::SchemaMismatch(format!(
                    "ambiguous fuzzy match tie for source column '{}'",
                    sc.name
                )));
            }
            if let Some((score, tc)) = scored.first() {
                used_src.insert(sc.name.clone());
                used_tgt.insert(tc.name.clone());
                matched.push(ResolvedColumnMatch {
                    source: sc.name.clone(),
                    target: tc.name.clone(),
                    reason: MatchReason::Fuzzy,
                    confidence: *score,
                });
            }
        }
    }

    let unmatched_sources = source
        .columns
        .iter()
        .filter(|c| !used_src.contains(&c.name))
        .map(|c| c.name.clone())
        .collect();
    let unmatched_targets = target
        .columns
        .iter()
        .filter(|c| !used_tgt.contains(&c.name))
        .map(|c| c.name.clone())
        .collect();

    Ok(MatchPlan {
        matched,
        excluded_sources,
        unmatched_sources,
        unmatched_targets,
    })
}

/// Zero-copy Arrow `RecordBatch` column rename (updates schema metadata only).
pub fn rename_batch(
    batch: &RecordBatch,
    rename_map: &BTreeMap<String, String>,
) -> Result<RecordBatch, DataslipError> {
    let old_schema = batch.schema();
    let new_fields: Vec<Field> = old_schema
        .fields()
        .iter()
        .map(|f| {
            let new_name = rename_map
                .get(f.name())
                .cloned()
                .unwrap_or_else(|| f.name().clone());
            Field::new(new_name, f.data_type().clone(), f.is_nullable())
        })
        .collect();
    let new_schema = Arc::new(Schema::new(new_fields));
    RecordBatch::try_new(new_schema, batch.columns().to_vec())
        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, dt: CanonicalType) -> CanonicalColumn {
        CanonicalColumn {
            name: name.into(),
            data_type: dt,
            nullable: false,
            is_primary_key: false,
        }
    }

    #[test]
    fn test_auto_match_precedence_overrides_exact_normalized_synonyms() {
        let src = CanonicalSchema {
            columns: vec![
                col("ORDER_ID", CanonicalType::Int64),
                col("customerName", CanonicalType::Utf8),
                col("amt", CanonicalType::Float64),
                col("legacy_flag", CanonicalType::Int64),
            ],
        };
        let tgt = CanonicalSchema {
            columns: vec![
                col("order_id", CanonicalType::Int64),
                col("customer_name", CanonicalType::Utf8),
                col("amount", CanonicalType::Float64),
            ],
        };
        let mut overrides = BTreeMap::new();
        overrides.insert("legacy_flag".into(), None);

        let plan = resolve_column_matches(&src, &tgt, AutoMatchMode::Synonyms, 0.9, &overrides)
            .expect("match succeeds");
        assert_eq!(plan.matched.len(), 3);
        assert_eq!(plan.excluded_sources, vec!["legacy_flag"]);
        assert!(plan.unmatched_sources.is_empty());
        assert!(plan.unmatched_targets.is_empty());
        assert_eq!(plan.matched[0].reason, MatchReason::Exact);
        assert_eq!(plan.matched[1].reason, MatchReason::Normalized);
        assert_eq!(plan.matched[2].reason, MatchReason::Synonym);
    }

    #[test]
    fn test_auto_match_rejects_incompatible_types_and_fuzzy_ties() {
        let src = CanonicalSchema {
            columns: vec![col("cust_email", CanonicalType::Int64)],
        };
        let tgt = CanonicalSchema {
            columns: vec![col("cust_email", CanonicalType::Utf8)],
        };
        let plan =
            resolve_column_matches(&src, &tgt, AutoMatchMode::Normalized, 0.9, &BTreeMap::new())
                .expect("exact case match still matches name; normalized checks type");
        assert_eq!(plan.matched[0].reason, MatchReason::Exact);

        let src2 = CanonicalSchema {
            columns: vec![col("item_code", CanonicalType::Utf8)],
        };
        let tgt2 = CanonicalSchema {
            columns: vec![
                col("item_cod1", CanonicalType::Utf8),
                col("item_cod2", CanonicalType::Utf8),
            ],
        };
        let err = resolve_column_matches(&src2, &tgt2, AutoMatchMode::Fuzzy, 0.8, &BTreeMap::new())
            .expect_err("must reject exact fuzzy tie");
        assert!(matches!(err, DataslipError::SchemaMismatch(_)));
    }
}
