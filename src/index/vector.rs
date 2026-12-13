//! Vector index. The first implementation is an exact scan over normalised
//! vectors held in memory, filtered by ACL before scoring. An approximate
//! index (HNSW) can replace it behind the same trait.

use std::collections::HashMap;
use std::sync::Arc;

use super::Filter;

#[derive(Clone, Debug)]
pub struct VectorEntry {
    pub chunk_id: i64,
    pub document_id: String,
    pub source_id: String,
    pub updated_at: Option<i64>,
    pub acl: Arc<[String]>,
    pub vector: Vec<f32>,
}

pub trait VectorIndex: Send + Sync {
    fn replace_document(&mut self, document_id: &str, entries: Vec<VectorEntry>);
    fn delete_document(&mut self, document_id: &str);
    fn set_acl(&mut self, document_id: &str, acl: &[String]);
    /// Top passages by cosine similarity that pass the filter: (chunk id, score).
    fn search(&self, query: &[f32], filter: &Filter, limit: usize) -> Vec<(i64, f32)>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Default)]
pub struct FlatIndex {
    entries: Vec<VectorEntry>,
    by_document: HashMap<String, Vec<usize>>,
}

impl FlatIndex {
    pub fn new() -> Self {
        Self::default()
    }

    fn rebuild_positions(&mut self) {
        self.by_document.clear();
        for (i, e) in self.entries.iter().enumerate() {
            self.by_document
                .entry(e.document_id.clone())
                .or_default()
                .push(i);
        }
    }
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

impl VectorIndex for FlatIndex {
    fn replace_document(&mut self, document_id: &str, entries: Vec<VectorEntry>) {
        if self.by_document.contains_key(document_id) {
            self.entries.retain(|e| e.document_id != document_id);
            self.entries.extend(entries);
            self.rebuild_positions();
        } else {
            let start = self.entries.len();
            let positions = (start..start + entries.len()).collect::<Vec<_>>();
            self.entries.extend(entries);
            if !positions.is_empty() {
                self.by_document.insert(document_id.to_string(), positions);
            }
        }
    }

    fn delete_document(&mut self, document_id: &str) {
        if self.by_document.remove(document_id).is_some() {
            self.entries.retain(|e| e.document_id != document_id);
            self.rebuild_positions();
        }
    }

    fn set_acl(&mut self, document_id: &str, acl: &[String]) {
        let shared: Arc<[String]> = acl.to_vec().into();
        if let Some(positions) = self.by_document.get(document_id) {
            for &i in positions {
                self.entries[i].acl = shared.clone();
            }
        }
    }

    fn search(&self, query: &[f32], filter: &Filter, limit: usize) -> Vec<(i64, f32)> {
        if filter.acl_tokens.is_empty() || limit == 0 {
            return Vec::new();
        }
        let mut scored: Vec<(i64, f32)> = self
            .entries
            .iter()
            .filter(|e| {
                e.acl
                    .iter()
                    .any(|t| filter.acl_tokens.iter().any(|a| a == t))
            })
            .filter(|e| {
                filter
                    .sources
                    .as_ref()
                    .is_none_or(|s| s.contains(&e.source_id))
            })
            .filter(|e| {
                filter
                    .updated_after
                    .is_none_or(|after| e.updated_at.unwrap_or(0) >= after)
            })
            .filter(|e| e.vector.len() == query.len())
            .map(|e| (e.chunk_id, dot(&e.vector, query)))
            .collect();
        let k = limit.min(scored.len());
        if k == 0 {
            return Vec::new();
        }
        scored.select_nth_unstable_by(k - 1, |a, b| b.1.total_cmp(&a.1));
        scored.truncate(k);
        scored.sort_by(|a, b| b.1.total_cmp(&a.1));
        scored
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(id: i64, doc: &str, v: [f32; 2], acl: &[&str]) -> VectorEntry {
        VectorEntry {
            chunk_id: id,
            document_id: doc.into(),
            source_id: "s".into(),
            updated_at: None,
            acl: acl.iter().map(|s| s.to_string()).collect::<Vec<_>>().into(),
            vector: v.to_vec(),
        }
    }

    fn f(tokens: &[&str]) -> Filter {
        Filter {
            acl_tokens: tokens.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn nearest_permitted_first() {
        let mut idx = FlatIndex::new();
        idx.replace_document("a", vec![e(1, "a", [1.0, 0.0], &["public"])]);
        idx.replace_document("b", vec![e(2, "b", [0.0, 1.0], &["public"])]);
        idx.replace_document("c", vec![e(3, "c", [0.9, 0.1], &["user:x"])]);
        let hits = idx.search(&[1.0, 0.0], &f(&["public"]), 5);
        assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), vec![1, 2]);
        let hits = idx.search(&[1.0, 0.0], &f(&["public", "user:x"]), 2);
        assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), vec![1, 3]);
    }

    #[test]
    fn replace_delete_and_acl_change() {
        let mut idx = FlatIndex::new();
        idx.replace_document(
            "a",
            vec![
                e(1, "a", [1.0, 0.0], &["public"]),
                e(2, "a", [0.0, 1.0], &["public"]),
            ],
        );
        idx.replace_document("b", vec![e(3, "b", [1.0, 0.0], &["public"])]);
        idx.replace_document("a", vec![e(4, "a", [1.0, 0.0], &["public"])]);
        assert_eq!(idx.len(), 2);
        idx.set_acl("b", &["user:y".into()]);
        assert_eq!(idx.search(&[1.0, 0.0], &f(&["public"]), 5), vec![(4, 1.0)]);
        idx.delete_document("a");
        assert!(idx.search(&[1.0, 0.0], &f(&["public"]), 5).is_empty());
        assert_eq!(idx.search(&[1.0, 0.0], &f(&["user:y"]), 5).len(), 1);
    }
}
