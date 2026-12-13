//! Runs connectors: one source at a time per source, batch by batch, saving
//! the cursor after each batch; and a scheduler that syncs due sources.

use anyhow::{Result, anyhow};
use serde::Serialize;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::connectors::{self, Event};
use crate::db::Source;
use crate::engine::{Engine, IngestStats};

#[derive(Clone, Debug, Default, Serialize)]
pub struct SyncReport {
    pub batches: usize,
    pub indexed: usize,
    pub unchanged: usize,
    pub acl_updated: usize,
    pub deleted: usize,
    pub groups: usize,
}

impl SyncReport {
    fn add(&mut self, s: IngestStats) {
        self.indexed += s.indexed;
        self.unchanged += s.unchanged;
        self.acl_updated += s.acl_updated;
        self.deleted += s.deleted;
    }
}

/// Marks a source as syncing for as long as it lives.
struct RunGuard<'a> {
    engine: &'a Engine,
    id: String,
}

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        self.engine
            .running_syncs
            .lock()
            .expect("running syncs")
            .remove(&self.id);
    }
}

/// Sync one source to the end of its current changes.
pub async fn sync_source(engine: &Engine, source: &Source) -> Result<SyncReport> {
    {
        let mut running = engine.running_syncs.lock().expect("running syncs");
        if !running.insert(source.id.clone()) {
            return Err(anyhow!("source {} is already syncing", source.name));
        }
    }
    let _guard = RunGuard {
        engine,
        id: source.id.clone(),
    };
    let result = run(engine, source).await;
    engine.store.finish_sync(
        &source.id,
        result.as_ref().err().map(|e| format!("{e:#}")).as_deref(),
    )?;
    result
}

async fn run(engine: &Engine, source: &Source) -> Result<SyncReport> {
    let connector = connectors::build(&engine.resolve_source(source)?)?;
    let mut cursor = engine
        .store
        .get_source(&source.tenant_id, &source.id)?
        .and_then(|s| s.cursor);
    let mut report = SyncReport::default();
    // Guard against a connector that never says it is done.
    for _ in 0..10_000 {
        let batch = connector.next_batch(cursor.as_deref()).await?;
        report.batches += 1;
        let mut upserts = Vec::new();
        let mut deletes = Vec::new();
        let mut retain: Option<HashSet<String>> = None;
        for event in batch.events {
            match event {
                Event::Upsert(d) => upserts.push(d),
                Event::Delete(id) => deletes.push(id),
                Event::Retain(ids) => retain = Some(ids.into_iter().collect()),
                Event::Group { group, members } => {
                    engine.store.replace_group_members(
                        &source.tenant_id,
                        &group,
                        &members,
                        &source.id,
                    )?;
                    report.groups += 1;
                }
                Event::Person { email, name } => {
                    engine
                        .store
                        .upsert_principal(&source.tenant_id, &email, name.as_deref())?
                }
            }
        }
        // Apply documents in slices so one huge batch embeds in steps.
        while !upserts.is_empty() {
            let rest = upserts.split_off(upserts.len().min(256));
            report.add(engine.upsert_documents(source, upserts).await?);
            upserts = rest;
        }
        report.deleted += engine.delete_documents(source, &deletes).await?;
        if let Some(keep) = retain {
            report.deleted += engine.retain_documents(source, &keep).await?;
        }
        engine
            .store
            .save_cursor(&source.id, batch.cursor.as_deref())?;
        cursor = batch.cursor;
        if !batch.more {
            return Ok(report);
        }
    }
    Err(anyhow!(
        "source {} returned too many batches in one run",
        source.name
    ))
}

/// Start a sync in the background unless one is already running.
pub fn spawn_sync(engine: Arc<Engine>, source: Source) -> bool {
    if engine
        .running_syncs
        .lock()
        .expect("running syncs")
        .contains(&source.id)
    {
        return false;
    }
    tokio::spawn(async move {
        match sync_source(&engine, &source).await {
            Ok(r) => {
                tracing::info!(source = %source.name, indexed = r.indexed, deleted = r.deleted, "sync finished")
            }
            Err(e) => {
                tracing::warn!(source = %source.name, error = %format!("{e:#}"), "sync failed")
            }
        }
    });
    true
}

/// Start a sync now, or, if one is running, run once more when it ends so
/// changes that arrived mid-run are not missed. For change notifications.
pub fn request_sync(engine: Arc<Engine>, source: Source) {
    if engine
        .running_syncs
        .lock()
        .expect("running syncs")
        .contains(&source.id)
    {
        engine
            .rerun_syncs
            .lock()
            .expect("rerun syncs")
            .insert(source.id.clone());
        return;
    }
    tokio::spawn(async move {
        loop {
            match sync_source(&engine, &source).await {
                Ok(r) => {
                    tracing::info!(source = %source.name, indexed = r.indexed, "sync after change notice finished")
                }
                Err(e) => {
                    tracing::warn!(source = %source.name, error = %format!("{e:#}"), "sync after change notice failed")
                }
            }
            if !engine
                .rerun_syncs
                .lock()
                .expect("rerun syncs")
                .remove(&source.id)
            {
                break;
            }
        }
    });
}

/// Every minute, start a sync for each source whose last one is older than
/// the sync interval. Push sources are never pulled.
pub async fn scheduler(engine: Arc<Engine>) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    loop {
        tick.tick().await;
        let sources = match engine.store.all_sources() {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "scheduler could not list sources");
                continue;
            }
        };
        let now = chrono::Utc::now();
        for s in sources.into_iter().filter(|s| s.kind != "push") {
            let due = s
                .last_sync_at
                .as_deref()
                .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                .is_none_or(|t| {
                    (now - t.with_timezone(&chrono::Utc))
                        .to_std()
                        .unwrap_or_default()
                        >= engine.sync_interval
                });
            if due {
                spawn_sync(engine.clone(), s);
            }
        }
    }
}
