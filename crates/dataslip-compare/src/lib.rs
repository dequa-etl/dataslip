//! Phase 2 Cross-Database Data Comparison Engine (`dataslip-compare`).
//!
//! Implements:
//! - Tier 1: Order-independent `(COUNT(*), SUM(hi64) mod 2^64, SUM(lo64) mod 2^64)`
//!   fingerprint (compatible with 64-bit SQL dialects including SQLite/MSSQL).
//! - Tier 3: True O(1)-memory two-cursor sorted merge-join diff.
//! - Chunked key lookups respecting per-dialect `max_bind_params`.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HashParity {
    Exact,
    Partial,
    Unsupported,
}

/// Order-independent table/bucket fingerprint using modular 64-bit sums.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Fingerprint {
    pub row_count: u64,
    pub hi64_sum: u64,
    pub lo64_sum: u64,
}

impl Fingerprint {
    pub fn add_row_hash(&mut self, hi64: u64, lo64: u64) {
        self.row_count = self.row_count.wrapping_add(1);
        self.hi64_sum = self.hi64_sum.wrapping_add(hi64);
        self.lo64_sum = self.lo64_sum.wrapping_add(lo64);
    }
}

/// Collision-free length-prefixed composite key encoder.
/// Distinguishes `("a|b", "c")` from `("a", "b|c")`, `None` from `""` and `"N"`,
/// and safely encodes arbitrary delimiters (`|`, `:`, `;`).
pub fn encode_composite_key(parts: &[Option<&str>]) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    for part in parts {
        match part {
            None => out.push_str("N;"),
            Some(s) => {
                let _ = write!(out, "{}:{s};", s.len());
            }
        }
    }
    out
}

/// Canonical row hash over normalized string tokens (distinct NULL sentinel).
/// Returns `(hi64, lo64)` derived from SHA-256.
pub fn canonical_row_hash(values: &[Option<&str>]) -> (u64, u64) {
    let mut hasher = Sha256::new();
    for (i, val) in values.iter().enumerate() {
        if i > 0 {
            hasher.update([0x1Eu8]); // ASCII Record Separator
        }
        match val {
            None => hasher.update(b"\x1FNULL\x1F"),
            Some(s) => {
                hasher.update((s.len() as u64).to_be_bytes());
                hasher.update(s.as_bytes());
            }
        }
    }
    let digest = hasher.finalize();
    let hi = u64::from_be_bytes(digest[0..8].try_into().unwrap());
    let lo = u64::from_be_bytes(digest[8..16].try_into().unwrap());
    (hi, lo)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiffKind {
    MissingInTarget,
    MissingInSource,
    ValueMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyHash {
    pub key: String,
    pub hi64: u64,
    pub lo64: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffRecord {
    pub key: String,
    pub kind: DiffKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CompareReport {
    pub total_source_rows: u64,
    pub total_target_rows: u64,
    pub matched_rows: u64,
    pub missing_in_target: u64,
    pub missing_in_source: u64,
    pub value_mismatches: u64,
    pub short_circuited_tier1: bool,
    pub rows_transferred: u64,
}

/// True O(1)-memory two-cursor sorted merge-join diff over PK-sorted `(key, hash)` streams.
pub fn merge_join_diff<I, J>(
    source: I,
    target: J,
    mut on_diff: impl FnMut(DiffRecord),
) -> CompareReport
where
    I: IntoIterator<Item = KeyHash>,
    J: IntoIterator<Item = KeyHash>,
{
    let mut s_iter = source.into_iter().peekable();
    let mut t_iter = target.into_iter().peekable();
    let mut report = CompareReport::default();

    loop {
        match (s_iter.peek(), t_iter.peek()) {
            (Some(s), Some(t)) => match s.key.cmp(&t.key) {
                std::cmp::Ordering::Less => {
                    let s = s_iter.next().unwrap();
                    report.total_source_rows += 1;
                    report.missing_in_target += 1;
                    report.rows_transferred += 1;
                    on_diff(DiffRecord {
                        key: s.key,
                        kind: DiffKind::MissingInTarget,
                    });
                }
                std::cmp::Ordering::Greater => {
                    let t = t_iter.next().unwrap();
                    report.total_target_rows += 1;
                    report.missing_in_source += 1;
                    report.rows_transferred += 1;
                    on_diff(DiffRecord {
                        key: t.key,
                        kind: DiffKind::MissingInSource,
                    });
                }
                std::cmp::Ordering::Equal => {
                    let s = s_iter.next().unwrap();
                    let t = t_iter.next().unwrap();
                    report.total_source_rows += 1;
                    report.total_target_rows += 1;
                    report.rows_transferred += 2;
                    if s.hi64 == t.hi64 && s.lo64 == t.lo64 {
                        report.matched_rows += 1;
                    } else {
                        report.value_mismatches += 1;
                        on_diff(DiffRecord {
                            key: s.key,
                            kind: DiffKind::ValueMismatch,
                        });
                    }
                }
            },
            (Some(_), None) => {
                let s = s_iter.next().unwrap();
                report.total_source_rows += 1;
                report.missing_in_target += 1;
                report.rows_transferred += 1;
                on_diff(DiffRecord {
                    key: s.key,
                    kind: DiffKind::MissingInTarget,
                });
            }
            (None, Some(_)) => {
                let t = t_iter.next().unwrap();
                report.total_target_rows += 1;
                report.missing_in_source += 1;
                report.rows_transferred += 1;
                on_diff(DiffRecord {
                    key: t.key,
                    kind: DiffKind::MissingInSource,
                });
            }
            (None, None) => break,
        }
    }

    report
}

/// Splits key lists into chunks respecting a connector's `max_bind_params` limit.
pub fn chunk_keys<T>(keys: &[T], max_bind_params: usize) -> Vec<&[T]> {
    let size = max_bind_params.max(1);
    keys.chunks(size).collect()
}

/// Computes Tier 1 fingerprint; returns short-circuited `CompareReport` immediately if equal.
pub fn compare_tier1_or_diff<I, J>(
    src_fp: Fingerprint,
    tgt_fp: Fingerprint,
    src_sorted: impl FnOnce() -> I,
    tgt_sorted: impl FnOnce() -> J,
    on_diff: impl FnMut(DiffRecord),
) -> CompareReport
where
    I: IntoIterator<Item = KeyHash>,
    J: IntoIterator<Item = KeyHash>,
{
    if src_fp == tgt_fp {
        return CompareReport {
            total_source_rows: src_fp.row_count,
            total_target_rows: tgt_fp.row_count,
            matched_rows: src_fp.row_count,
            short_circuited_tier1: true,
            rows_transferred: 0,
            ..Default::default()
        };
    }
    merge_join_diff(src_sorted(), tgt_sorted(), on_diff)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_canonical_hash_distinguishes_null_from_empty_string() {
        let h_null = canonical_row_hash(&[None]);
        let h_empty = canonical_row_hash(&[Some("")]);
        assert_ne!(h_null, h_empty);
    }

    #[test]
    fn test_tier1_fingerprint_is_order_independent_and_short_circuits() {
        let h1 = canonical_row_hash(&[Some("1"), Some("alice")]);
        let h2 = canonical_row_hash(&[Some("2"), Some("bob")]);

        let mut fp_src = Fingerprint::default();
        fp_src.add_row_hash(h1.0, h1.1);
        fp_src.add_row_hash(h2.0, h2.1);

        let mut fp_tgt = Fingerprint::default();
        fp_tgt.add_row_hash(h2.0, h2.1);
        fp_tgt.add_row_hash(h1.0, h1.1);

        assert_eq!(fp_src, fp_tgt);

        let mut diffs = Vec::new();
        let report = compare_tier1_or_diff(
            fp_src,
            fp_tgt,
            || -> Vec<KeyHash> { panic!("must not transfer rows on Tier 1 match") },
            || -> Vec<KeyHash> { panic!("must not transfer rows on Tier 1 match") },
            |d| diffs.push(d),
        );
        assert!(report.short_circuited_tier1);
        assert_eq!(report.rows_transferred, 0);
        assert_eq!(report.matched_rows, 2);
        assert!(diffs.is_empty());
    }

    #[test]
    fn test_merge_join_diff_handles_composite_keys_and_all_diff_kinds() {
        let h_same = canonical_row_hash(&[Some("100.0")]);
        let h_diff_a = canonical_row_hash(&[Some("50.0")]);
        let h_diff_b = canonical_row_hash(&[Some("55.0")]);

        let src = vec![
            KeyHash {
                key: "t1|1".into(),
                hi64: h_same.0,
                lo64: h_same.1,
            },
            KeyHash {
                key: "t1|2".into(),
                hi64: h_diff_a.0,
                lo64: h_diff_a.1,
            },
            KeyHash {
                key: "t1|3".into(),
                hi64: h_same.0,
                lo64: h_same.1,
            },
        ];
        let tgt = vec![
            KeyHash {
                key: "t1|1".into(),
                hi64: h_same.0,
                lo64: h_same.1,
            },
            KeyHash {
                key: "t1|2".into(),
                hi64: h_diff_b.0,
                lo64: h_diff_b.1,
            },
            KeyHash {
                key: "t1|4".into(),
                hi64: h_same.0,
                lo64: h_same.1,
            },
        ];

        let mut diffs = Vec::new();
        let report = merge_join_diff(src, tgt, |d| diffs.push(d));
        assert_eq!(report.matched_rows, 1);
        assert_eq!(report.value_mismatches, 1);
        assert_eq!(report.missing_in_target, 1);
        assert_eq!(report.missing_in_source, 1);
        assert_eq!(
            diffs,
            vec![
                DiffRecord {
                    key: "t1|2".into(),
                    kind: DiffKind::ValueMismatch
                },
                DiffRecord {
                    key: "t1|3".into(),
                    kind: DiffKind::MissingInTarget
                },
                DiffRecord {
                    key: "t1|4".into(),
                    kind: DiffKind::MissingInSource
                },
            ]
        );
    }

    #[test]
    fn test_chunk_keys_respects_max_bind_params() {
        let keys: Vec<i64> = (0..2500).collect();
        let chunks = chunk_keys(&keys, 1000);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].len(), 1000);
        assert_eq!(chunks[1].len(), 1000);
        assert_eq!(chunks[2].len(), 500);
    }

    #[test]
    fn test_encode_composite_key_collision_resistant() {
        let k1 = encode_composite_key(&[Some("a|b"), Some("c")]);
        let k2 = encode_composite_key(&[Some("a"), Some("b|c")]);
        assert_ne!(k1, k2);
        assert_eq!(k1, "3:a|b;1:c;");
        assert_eq!(k2, "1:a;3:b|c;");

        let k_null = encode_composite_key(&[None, Some("c")]);
        let k_empty = encode_composite_key(&[Some(""), Some("c")]);
        let k_literal_n = encode_composite_key(&[Some("N"), Some("c")]);
        assert_ne!(k_null, k_empty);
        assert_ne!(k_null, k_literal_n);
        assert_ne!(k_empty, k_literal_n);

        // Delimiter injection inside a value cannot collide with a separate part.
        let k_inject_a = encode_composite_key(&[Some("a:1;1:b"), Some("")]);
        let k_inject_b = encode_composite_key(&[Some("a:1"), Some("b")]);
        assert_ne!(k_inject_a, k_inject_b);
    }
}
