//! A folder of documents: Markdown and text, PDF, Word, PowerPoint,
//! spreadsheets and HTML (see [`crate::parse`]).
//!
//! Permissions come from `.quarry-acl` files: one token per line, applying to
//! the folder it sits in and everything below, until a deeper `.quarry-acl`
//! replaces it. Without any, the source's `default_acl` applies (default
//! `["public"]`). The cursor is the newest modification time seen, so an
//! unchanged file is not read again.

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use super::{Batch, Connector, Event};
use crate::engine::IncomingDocument;

const ACL_FILE: &str = ".quarry-acl";

#[derive(Deserialize)]
struct FilesConfig {
    path: PathBuf,
    #[serde(default = "default_acl")]
    default_acl: Vec<String>,
    /// Prefix for document links, such as a repository's web URL.
    #[serde(default)]
    url_prefix: Option<String>,
}

fn default_acl() -> Vec<String> {
    vec![crate::acl::PUBLIC.to_string()]
}

pub struct FilesConnector {
    root: PathBuf,
    default_acl: Vec<String>,
    url_prefix: Option<String>,
}

impl FilesConnector {
    pub fn from_config(config: &serde_json::Value) -> Result<Self> {
        let c: FilesConfig =
            serde_json::from_value(config.clone()).context("files source config")?;
        Ok(FilesConnector {
            root: c.path,
            default_acl: c.default_acl,
            url_prefix: c.url_prefix,
        })
    }

    fn read_acl(dir: &Path) -> Option<Vec<String>> {
        let text = std::fs::read_to_string(dir.join(ACL_FILE)).ok()?;
        Some(
            text.lines()
                .map(|l| l.split('#').next().unwrap_or("").trim().to_string())
                .filter(|l| !l.is_empty())
                .collect(),
        )
    }

    /// The ACL that applies to `dir`: the nearest `.quarry-acl` at or above it.
    fn acl_for(&self, dir: &Path, cache: &mut HashMap<PathBuf, Vec<String>>) -> Vec<String> {
        if let Some(acl) = cache.get(dir) {
            return acl.clone();
        }
        let acl = match Self::read_acl(dir) {
            Some(acl) => acl,
            None if dir == self.root => self.default_acl.clone(),
            None => match dir.parent() {
                Some(parent) if parent.starts_with(&self.root) => self.acl_for(parent, cache),
                _ => self.default_acl.clone(),
            },
        };
        cache.insert(dir.to_path_buf(), acl.clone());
        acl
    }

    fn title(rel: &str, text: &str) -> String {
        let name = rel.rsplit('/').next().unwrap_or(rel);
        if !matches!(
            crate::parse::extension(name).as_str(),
            "md" | "markdown" | "mdx"
        ) {
            return name.to_string();
        }
        text.lines()
            .find_map(|l| l.trim().strip_prefix("# ").map(|t| t.trim().to_string()))
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| name.to_string())
    }
}

#[async_trait]
impl Connector for FilesConnector {
    async fn next_batch(&self, cursor: Option<&str>) -> Result<Batch> {
        if !self.root.is_dir() {
            bail!("files source folder {} does not exist", self.root.display());
        }
        let since: u128 = cursor.and_then(|c| c.parse().ok()).unwrap_or(0);
        let mut newest = since;
        let mut events = Vec::new();
        let mut present = Vec::new();
        let mut acl_cache = HashMap::new();
        // A changed .quarry-acl changes the files under it; re-read them all.
        let mut acl_changed_dirs: Vec<PathBuf> = Vec::new();
        for entry in walkdir::WalkDir::new(&self.root).follow_links(false) {
            let entry = entry?;
            if entry.file_type().is_file() && entry.file_name() == ACL_FILE {
                let m = mtime_nanos(entry.path())?;
                newest = newest.max(m);
                if m > since {
                    acl_changed_dirs
                        .push(entry.path().parent().unwrap_or(&self.root).to_path_buf());
                }
            }
        }
        for entry in walkdir::WalkDir::new(&self.root)
            .follow_links(false)
            .sort_by_file_name()
        {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = path
                .strip_prefix(&self.root)?
                .to_string_lossy()
                .replace('\\', "/");
            if rel.split('/').any(|part| part.starts_with('.')) {
                continue;
            }
            if !crate::parse::supported(&rel)
                || entry.metadata()?.len() > crate::parse::MAX_FILE_BYTES as u64
            {
                continue;
            }
            present.push(rel.clone());
            let m = mtime_nanos(path)?;
            newest = newest.max(m);
            let under_changed_acl = acl_changed_dirs.iter().any(|d| path.starts_with(d));
            if m <= since && !under_changed_acl {
                continue;
            }
            let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
            let text = match crate::parse::extract(&rel, &bytes) {
                Ok(Some(t)) => t,
                Ok(None) => continue,
                Err(e) => {
                    // One unreadable file must not stop the source; it stays
                    // listed as present so an older copy is not deleted.
                    tracing::warn!(file = %rel, error = %format!("{e:#}"), "skipping a file that could not be read");
                    continue;
                }
            };
            let dir = path.parent().unwrap_or(&self.root);
            events.push(Event::Upsert(IncomingDocument {
                title: Self::title(&rel, &text),
                url: self
                    .url_prefix
                    .as_ref()
                    .map(|p| format!("{}/{}", p.trim_end_matches('/'), rel)),
                author: None,
                updated_at: Some((m / 1_000_000_000) as i64),
                acl: self.acl_for(dir, &mut acl_cache),
                external_id: rel,
                text,
                file: None,
            }));
        }
        events.push(Event::Retain(present));
        Ok(Batch {
            events,
            cursor: Some(newest.to_string()),
            more: false,
        })
    }
}

fn mtime_nanos(path: &Path) -> Result<u128> {
    Ok(std::fs::metadata(path)?
        .modified()?
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0))
}
