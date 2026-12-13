//! Search request and response types, and reciprocal rank fusion.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const DEFAULT_LIMIT: usize = 10;
pub const MAX_LIMIT: usize = 50;
/// Candidates each retriever contributes before fusion.
pub const CANDIDATES: usize = 50;
/// The usual RRF constant; larger values flatten the curve.
pub const RRF_K: f32 = 60.0;
pub const SNIPPET_BYTES: usize = 700;
/// Candidates handed to a reranker, when one is configured.
pub const RERANK_CANDIDATES: usize = 30;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SearchRequest {
    pub query: String,
    #[serde(default)]
    pub limit: Option<usize>,
    /// Source ids or names; all sources when absent.
    #[serde(default)]
    pub sources: Option<Vec<String>>,
    /// Unix seconds; only documents updated at or after.
    #[serde(default)]
    pub updated_after: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SearchHit {
    pub document_id: String,
    pub chunk_id: i64,
    pub title: String,
    pub url: Option<String>,
    pub source_id: String,
    pub source_kind: String,
    pub source_name: String,
    pub snippet: String,
    pub updated_at: Option<String>,
    pub score: f32,
}

/// Fuse ranked lists of chunk ids. Each list contributes `1 / (k + rank)`
/// for every item, with rank starting at 1. Returns ids by fused score.
pub fn reciprocal_rank_fusion(lists: &[Vec<i64>], k: f32) -> Vec<(i64, f32)> {
    let mut scores: HashMap<i64, f32> = HashMap::new();
    for list in lists {
        for (rank, id) in list.iter().enumerate() {
            *scores.entry(*id).or_default() += 1.0 / (k + rank as f32 + 1.0);
        }
    }
    let mut out: Vec<(i64, f32)> = scores.into_iter().collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn items_in_both_lists_win() {
        let fused = reciprocal_rank_fusion(&[vec![1, 2, 3], vec![3, 4, 1]], 60.0);
        let order: Vec<i64> = fused.iter().map(|f| f.0).collect();
        assert_eq!(&order[..2], &[1, 3]);
        assert_eq!(order.len(), 4);
    }

    #[test]
    fn one_empty_list_keeps_the_other_order() {
        let fused = reciprocal_rank_fusion(&[vec![], vec![7, 8]], 60.0);
        assert_eq!(fused.iter().map(|f| f.0).collect::<Vec<_>>(), vec![7, 8]);
    }
}
