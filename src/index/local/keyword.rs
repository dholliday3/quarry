//! Keyword index: Tantivy BM25 over passage title and text, with the ACL,
//! source and update time indexed for filtering.

use anyhow::Result;
use std::ops::Bound;
use std::path::Path;
use std::sync::Mutex;
use tantivy::collector::TopDocs;
use tantivy::query::{BooleanQuery, Occur, Query, QueryParser, RangeQuery, TermQuery};
use tantivy::schema::{
    FAST, Field, INDEXED, IndexRecordOption, STORED, STRING, Schema, TEXT, Value,
};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term, doc};

use crate::index::Filter;
use crate::model::IndexedPassage;

pub struct KeywordIndex {
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter>,
    f_chunk: Field,
    f_doc: Field,
    f_source: Field,
    f_title: Field,
    f_body: Field,
    f_acl: Field,
    f_updated: Field,
}

fn schema() -> Schema {
    let mut b = Schema::builder();
    b.add_i64_field("chunk_id", INDEXED | STORED | FAST);
    b.add_text_field("doc_id", STRING | STORED);
    b.add_text_field("source", STRING);
    b.add_text_field("title", TEXT);
    b.add_text_field("body", TEXT);
    b.add_text_field("acl", STRING);
    b.add_i64_field("updated", INDEXED | FAST);
    b.build()
}

impl KeywordIndex {
    pub fn open(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let index = match Index::open_in_dir(dir) {
            Ok(i) => i,
            Err(_) => Index::create_in_dir(dir, schema())?,
        };
        Self::from_index(index)
    }

    pub fn in_memory() -> Result<Self> {
        Self::from_index(Index::create_in_ram(schema()))
    }

    fn from_index(index: Index) -> Result<Self> {
        let s = index.schema();
        let field = |name: &str| s.get_field(name);
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        let writer = index.writer(30_000_000)?;
        Ok(KeywordIndex {
            f_chunk: field("chunk_id")?,
            f_doc: field("doc_id")?,
            f_source: field("source")?,
            f_title: field("title")?,
            f_body: field("body")?,
            f_acl: field("acl")?,
            f_updated: field("updated")?,
            index,
            reader,
            writer: Mutex::new(writer),
        })
    }

    /// Replace every passage of a document. Call `commit` to make it visible.
    pub fn replace_document(&self, document_id: &str, passages: &[IndexedPassage]) -> Result<()> {
        let writer = self.writer.lock().expect("tantivy writer poisoned");
        writer.delete_term(Term::from_field_text(self.f_doc, document_id));
        for p in passages {
            let mut d = doc!(
                self.f_chunk => p.chunk_id,
                self.f_doc => p.document_id.as_str(),
                self.f_source => p.source_id.as_str(),
                self.f_title => p.title.as_str(),
                self.f_body => p.text.as_str(),
                self.f_updated => p.updated_at.unwrap_or(0),
            );
            for t in &p.acl {
                d.add_text(self.f_acl, t);
            }
            writer.add_document(d)?;
        }
        Ok(())
    }

    /// Passages in the index, after the last commit.
    pub fn num_docs(&self) -> u64 {
        self.reader.searcher().num_docs()
    }

    /// Add passages without deleting anything first; for rebuilds.
    pub fn add_passages(&self, passages: &[IndexedPassage]) -> Result<()> {
        let mut by_doc: std::collections::HashMap<&str, Vec<IndexedPassage>> =
            std::collections::HashMap::new();
        for p in passages {
            by_doc
                .entry(p.document_id.as_str())
                .or_default()
                .push(p.clone());
        }
        for (doc, ps) in by_doc {
            self.replace_document(doc, &ps)?;
        }
        Ok(())
    }

    pub fn delete_document(&self, document_id: &str) {
        let writer = self.writer.lock().expect("tantivy writer poisoned");
        writer.delete_term(Term::from_field_text(self.f_doc, document_id));
    }

    pub fn commit(&self) -> Result<()> {
        self.writer
            .lock()
            .expect("tantivy writer poisoned")
            .commit()?;
        self.reader.reload()?;
        Ok(())
    }

    /// Top passages by BM25 that pass the filter: (chunk id, score).
    pub fn search(&self, query: &str, filter: &Filter, limit: usize) -> Result<Vec<(i64, f32)>> {
        if filter.acl_tokens.is_empty() || query.trim().is_empty() {
            return Ok(Vec::new());
        }
        let mut parser = QueryParser::for_index(&self.index, vec![self.f_title, self.f_body]);
        parser.set_field_boost(self.f_title, 2.0);
        let (text_query, _errors) = parser.parse_query_lenient(query);

        let any_of = |field: Field, values: &[String]| -> Box<dyn Query> {
            Box::new(BooleanQuery::new(
                values
                    .iter()
                    .map(|v| {
                        let q: Box<dyn Query> = Box::new(TermQuery::new(
                            Term::from_field_text(field, v),
                            IndexRecordOption::Basic,
                        ));
                        (Occur::Should, q)
                    })
                    .collect(),
            ))
        };

        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![
            (Occur::Must, text_query),
            (Occur::Must, any_of(self.f_acl, &filter.acl_tokens)),
        ];
        if let Some(sources) = &filter.sources {
            if sources.is_empty() {
                return Ok(Vec::new());
            }
            clauses.push((Occur::Must, any_of(self.f_source, sources)));
        }
        if let Some(after) = filter.updated_after {
            clauses.push((
                Occur::Must,
                Box::new(RangeQuery::new(
                    Bound::Included(Term::from_field_i64(self.f_updated, after)),
                    Bound::Unbounded,
                )),
            ));
        }
        let query = BooleanQuery::new(clauses);
        let searcher = self.reader.searcher();
        let top = searcher.search(&query, &TopDocs::with_limit(limit).order_by_score())?;
        let mut out = Vec::with_capacity(top.len());
        for (score, addr) in top {
            let d: TantivyDocument = searcher.doc(addr)?;
            if let Some(id) = d.get_first(self.f_chunk).and_then(|v| v.as_i64()) {
                out.push((id, score));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: i64, doc: &str, text: &str, acl: &[&str]) -> IndexedPassage {
        IndexedPassage {
            chunk_id: id,
            document_id: doc.into(),
            source_id: "src_a".into(),
            title: format!("Title {doc}"),
            text: text.into(),
            updated_at: Some(100 * id),
            acl: acl.iter().map(|s| s.to_string()).collect(),
            embedding: Vec::new(),
        }
    }

    fn filter(tokens: &[&str]) -> Filter {
        Filter {
            acl_tokens: tokens.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn acl_filters_before_ranking() {
        let k = KeywordIndex::in_memory().unwrap();
        k.replace_document(
            "d1",
            &[entry(1, "d1", "quarterly revenue forecast", &["public"])],
        )
        .unwrap();
        k.replace_document(
            "d2",
            &[entry(
                2,
                "d2",
                "revenue revenue revenue secret",
                &["user:ceo@x.com"],
            )],
        )
        .unwrap();
        k.commit().unwrap();
        let hits = k.search("revenue", &filter(&["public"]), 10).unwrap();
        assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), vec![1]);
        let hits = k
            .search("revenue", &filter(&["public", "user:ceo@x.com"]), 10)
            .unwrap();
        assert_eq!(hits[0].0, 2);
        assert!(k.search("revenue", &filter(&[]), 10).unwrap().is_empty());
    }

    #[test]
    fn replace_and_delete_and_filters() {
        let k = KeywordIndex::in_memory().unwrap();
        k.replace_document("d1", &[entry(1, "d1", "old words", &["public"])])
            .unwrap();
        k.commit().unwrap();
        k.replace_document("d1", &[entry(3, "d1", "new words", &["public"])])
            .unwrap();
        k.commit().unwrap();
        assert!(
            k.search("old", &filter(&["public"]), 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(k.search("new", &filter(&["public"]), 10).unwrap()[0].0, 3);
        let mut f = filter(&["public"]);
        f.updated_after = Some(301);
        assert!(k.search("new", &f, 10).unwrap().is_empty());
        f.updated_after = Some(300);
        assert_eq!(k.search("new", &f, 10).unwrap().len(), 1);
        f.sources = Some(vec!["src_other".into()]);
        assert!(k.search("new", &f, 10).unwrap().is_empty());
        k.delete_document("d1");
        k.commit().unwrap();
        assert!(
            k.search("new", &filter(&["public"]), 10)
                .unwrap()
                .is_empty()
        );
        // Query syntax from a model must not error.
        assert!(
            k.search("AND ( \"unclosed", &filter(&["public"]), 10)
                .is_ok()
        );
    }
}
