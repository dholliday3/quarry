//! Vector index. Small workspaces get an exact scan over normalised vectors;
//! past a threshold, an HNSW graph (`hnsw_rs`) answers instead. Both apply the
//! permission filter before results are returned, and a very selective filter
//! falls back to an exact scan over just the permitted passages, which is
//! both faster and exact when few passages qualify.
//!
//! HNSW has no deletion, so deleted passages become tombstones the filter
//! skips, and the graph is rebuilt once a quarter of it is dead.

use hnsw_rs::prelude::{DistDot, Hnsw};
use std::collections::HashMap;
use std::sync::Arc;

use super::Filter;

/// Passages per workspace above which the HNSW graph is built.
pub const DEFAULT_HNSW_THRESHOLD: usize = 20_000;
/// Below this share of permitted passages, scan them exactly instead.
const SELECTIVE_SHARE: f32 = 0.05;
const MAX_CONNECTIONS: usize = 24;
const EF_CONSTRUCTION: usize = 200;
const MAX_LAYERS: usize = 16;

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

pub struct TieredIndex {
    /// Slot = the id HNSW knows a passage by. `None` is a tombstone.
    slots: Vec<Option<VectorEntry>>,
    by_document: HashMap<String, Vec<usize>>,
    live: usize,
    threshold: usize,
    hnsw: Option<Hnsw<'static, f32, DistDot>>,
}

impl Default for TieredIndex {
    fn default() -> Self {
        Self::new(DEFAULT_HNSW_THRESHOLD)
    }
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn passes(e: &VectorEntry, filter: &Filter) -> bool {
    e.acl
        .iter()
        .any(|t| filter.acl_tokens.iter().any(|a| a == t))
        && filter
            .sources
            .as_ref()
            .is_none_or(|s| s.contains(&e.source_id))
        && filter
            .updated_after
            .is_none_or(|after| e.updated_at.unwrap_or(0) >= after)
}

impl TieredIndex {
    /// An index that switches to HNSW above `threshold` passages.
    pub fn new(threshold: usize) -> Self {
        TieredIndex {
            slots: Vec::new(),
            by_document: HashMap::new(),
            live: 0,
            threshold,
            hnsw: None,
        }
    }

    pub fn uses_hnsw(&self) -> bool {
        self.hnsw.is_some()
    }

    fn new_graph(capacity: usize) -> Hnsw<'static, f32, DistDot> {
        Hnsw::new(
            MAX_CONNECTIONS,
            capacity.max(1024),
            MAX_LAYERS,
            EF_CONSTRUCTION,
            DistDot,
        )
    }

    /// Compact the slots and build a new graph over the live passages, or
    /// drop the graph when the index has shrunk below the threshold.
    fn rebuild(&mut self) {
        let live: Vec<VectorEntry> = self.slots.drain(..).flatten().collect();
        self.by_document.clear();
        self.live = live.len();
        for (i, e) in live.iter().enumerate() {
            self.by_document
                .entry(e.document_id.clone())
                .or_default()
                .push(i);
        }
        self.slots = live.into_iter().map(Some).collect();
        if self.live <= self.threshold {
            self.hnsw = None;
            return;
        }
        let graph = Self::new_graph(self.slots.len() * 2);
        let data: Vec<(&Vec<f32>, usize)> = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.as_ref().map(|e| (&e.vector, i)))
            .collect();
        graph.parallel_insert(&data);
        self.hnsw = Some(graph);
    }

    fn remove_slots(&mut self, document_id: &str) {
        if let Some(slots) = self.by_document.remove(document_id) {
            for s in slots {
                if self.slots[s].take().is_some() {
                    self.live -= 1;
                }
            }
        }
    }

    fn maybe_rebuild(&mut self) {
        let dead = self.slots.len() - self.live;
        let too_dead = self.hnsw.is_some() && dead * 4 > self.slots.len();
        let grew_past = self.hnsw.is_none() && self.live > self.threshold;
        let shrank_below = self.hnsw.is_some() && self.live <= self.threshold / 2;
        if too_dead || grew_past || shrank_below {
            self.rebuild();
        }
    }

    fn exact(&self, query: &[f32], filter: &Filter, limit: usize) -> Vec<(i64, f32)> {
        let mut scored: Vec<(i64, f32)> = self
            .slots
            .iter()
            .flatten()
            .filter(|e| e.vector.len() == query.len() && passes(e, filter))
            .map(|e| (e.chunk_id, dot(&e.vector, query)))
            .collect();
        top_k(&mut scored, limit);
        scored
    }
}

fn top_k(scored: &mut Vec<(i64, f32)>, k: usize) {
    let k = k.min(scored.len());
    if k == 0 {
        scored.clear();
        return;
    }
    scored.select_nth_unstable_by(k - 1, |a, b| b.1.total_cmp(&a.1));
    scored.truncate(k);
    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
}

impl VectorIndex for TieredIndex {
    fn replace_document(&mut self, document_id: &str, entries: Vec<VectorEntry>) {
        self.remove_slots(document_id);
        let mut slots = Vec::with_capacity(entries.len());
        for e in entries {
            let slot = self.slots.len();
            if let Some(graph) = &self.hnsw {
                graph.insert((&e.vector, slot));
            }
            self.slots.push(Some(e));
            slots.push(slot);
            self.live += 1;
        }
        if !slots.is_empty() {
            self.by_document.insert(document_id.to_string(), slots);
        }
        self.maybe_rebuild();
    }

    fn delete_document(&mut self, document_id: &str) {
        self.remove_slots(document_id);
        self.maybe_rebuild();
    }

    fn set_acl(&mut self, document_id: &str, acl: &[String]) {
        let shared: Arc<[String]> = acl.to_vec().into();
        if let Some(slots) = self.by_document.get(document_id) {
            for &s in slots {
                if let Some(e) = self.slots[s].as_mut() {
                    e.acl = shared.clone();
                }
            }
        }
    }

    fn search(&self, query: &[f32], filter: &Filter, limit: usize) -> Vec<(i64, f32)> {
        if filter.acl_tokens.is_empty() || limit == 0 || self.live == 0 {
            return Vec::new();
        }
        let Some(graph) = &self.hnsw else {
            return self.exact(query, filter, limit);
        };
        let permitted = self
            .slots
            .iter()
            .flatten()
            .filter(|e| passes(e, filter))
            .count();
        if (permitted as f32) < self.live as f32 * SELECTIVE_SHARE {
            return self.exact(query, filter, limit);
        }
        let keep = |id: &usize| {
            self.slots
                .get(*id)
                .and_then(Option::as_ref)
                .is_some_and(|e| passes(e, filter))
        };
        let ef = (limit * 4).max(96);
        graph
            .search_filter(query, limit, ef, Some(&keep))
            .into_iter()
            .filter_map(|n| {
                self.slots
                    .get(n.d_id)
                    .and_then(Option::as_ref)
                    .map(|e| (e.chunk_id, dot(&e.vector, query)))
            })
            .collect()
    }

    fn len(&self) -> usize {
        self.live
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(id: i64, doc: &str, v: Vec<f32>, acl: &[&str]) -> VectorEntry {
        VectorEntry {
            chunk_id: id,
            document_id: doc.into(),
            source_id: "s".into(),
            updated_at: None,
            acl: acl.iter().map(|s| s.to_string()).collect::<Vec<_>>().into(),
            vector: v,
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
        let mut idx = TieredIndex::default();
        idx.replace_document("a", vec![e(1, "a", vec![1.0, 0.0], &["public"])]);
        idx.replace_document("b", vec![e(2, "b", vec![0.0, 1.0], &["public"])]);
        idx.replace_document("c", vec![e(3, "c", vec![0.9, 0.1], &["user:x"])]);
        let hits = idx.search(&[1.0, 0.0], &f(&["public"]), 5);
        assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), vec![1, 2]);
        let hits = idx.search(&[1.0, 0.0], &f(&["public", "user:x"]), 2);
        assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), vec![1, 3]);
    }

    #[test]
    fn replace_delete_and_acl_change() {
        let mut idx = TieredIndex::default();
        idx.replace_document(
            "a",
            vec![
                e(1, "a", vec![1.0, 0.0], &["public"]),
                e(2, "a", vec![0.0, 1.0], &["public"]),
            ],
        );
        idx.replace_document("b", vec![e(3, "b", vec![1.0, 0.0], &["public"])]);
        idx.replace_document("a", vec![e(4, "a", vec![1.0, 0.0], &["public"])]);
        assert_eq!(idx.len(), 2);
        idx.set_acl("b", &["user:y".into()]);
        assert_eq!(idx.search(&[1.0, 0.0], &f(&["public"]), 5), vec![(4, 1.0)]);
        idx.delete_document("a");
        assert!(idx.search(&[1.0, 0.0], &f(&["public"]), 5).is_empty());
        assert_eq!(idx.search(&[1.0, 0.0], &f(&["user:y"]), 5).len(), 1);
    }

    /// A deterministic pseudo-random unit vector.
    fn random_unit(seed: &mut u64, dims: usize) -> Vec<f32> {
        let mut v: Vec<f32> = (0..dims)
            .map(|_| {
                *seed ^= *seed << 13;
                *seed ^= *seed >> 7;
                *seed ^= *seed << 17;
                (*seed % 2001) as f32 / 1000.0 - 1.0
            })
            .collect();
        crate::embed::normalize(&mut v);
        v
    }

    #[test]
    fn hnsw_matches_exact_search_with_permissions() {
        let dims = 48;
        let mut seed = 0x9e3779b97f4a7c15u64;
        let mut idx = TieredIndex::new(1_000);
        let mut exact = TieredIndex::new(usize::MAX);
        for i in 0..4_000i64 {
            // Every fourth passage belongs to a private group.
            let acl: &[&str] = if i % 4 == 0 {
                &["group:private"]
            } else {
                &["public"]
            };
            let entry = e(i, &format!("d{i}"), random_unit(&mut seed, dims), acl);
            idx.replace_document(&format!("d{i}"), vec![entry.clone()]);
            exact.replace_document(&format!("d{i}"), vec![entry]);
        }
        assert!(idx.uses_hnsw());
        assert!(!exact.uses_hnsw());

        let public = f(&["public"]);
        let (mut found, mut total) = (0, 0);
        for _ in 0..40 {
            let q = random_unit(&mut seed, dims);
            let want: Vec<i64> = exact
                .search(&q, &public, 10)
                .into_iter()
                .map(|h| h.0)
                .collect();
            let got: Vec<i64> = idx
                .search(&q, &public, 10)
                .into_iter()
                .map(|h| h.0)
                .collect();
            assert!(got.iter().all(|id| id % 4 != 0), "a private passage leaked");
            found += want.iter().filter(|id| got.contains(id)).count();
            total += want.len();
        }
        let recall = found as f32 / total as f32;
        assert!(recall >= 0.9, "recall {recall}");

        // A selective filter falls back to an exact scan.
        let q = random_unit(&mut seed, dims);
        let mut tiny = idx.search(&q, &f(&["group:private"]), 5);
        tiny.retain(|h| h.0 % 4 == 0);
        assert_eq!(tiny.len(), 5);

        // Deleting most of the index rebuilds it and keeps answers right.
        for i in 0..3_500i64 {
            idx.delete_document(&format!("d{i}"));
        }
        assert_eq!(idx.len(), 500);
        assert!(!idx.uses_hnsw(), "shrank below half the threshold");
        assert!(
            idx.search(&q, &public, 50)
                .iter()
                .all(|h| h.0 >= 3_500 && h.0 % 4 != 0)
        );
    }
}
