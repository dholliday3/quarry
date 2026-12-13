//! Runs connectors: one source at a time per source, batch by batch, saving
//! the cursor after each batch; and a scheduler that syncs due sources.

use anyhow::{Result, anyhow};
use serde::Serialize;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::connectors::{self, Connector, Event};
use crate::engine::{Engine, IngestStats};
use crate::model::Source;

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
    fn merge(&mut self, o: SyncReport) {
        self.batches += o.batches;
        self.indexed += o.indexed;
        self.unchanged += o.unchanged;
        self.acl_updated += o.acl_updated;
        self.deleted += o.deleted;
        self.groups += o.groups;
    }

    fn add(&mut self, s: IngestStats) {
        self.indexed += s.indexed;
        self.unchanged += s.unchanged;
        self.acl_updated += s.acl_updated;
        self.deleted += s.deleted;
    }
}

/// How long a sync's lease lasts without renewal; renewed after every batch.
/// A process that dies mid-sync loses the source for at most this long.
pub const LEASE: Duration = Duration::from_secs(300);

/// What happened when a sync was asked to start.
#[derive(Debug)]
pub enum SyncOutcome {
    Done(SyncReport),
    /// Another sync (here or on another process) holds the source's lease.
    AlreadyRunning,
}

/// Sync one source to the end of its current changes, unless another sync
/// holds it; then run again if someone asked for a sync meanwhile.
pub async fn sync_source(engine: &Engine, source: &Source) -> Result<SyncReport> {
    match sync_once(engine, source, None).await? {
        SyncOutcome::Done(r) => Ok(r),
        SyncOutcome::AlreadyRunning => Err(anyhow!("source {} is already syncing", source.name)),
    }
}

/// Sync one source with a given connector instead of the one its kind names;
/// for connectors built outside `connectors::build`, and tests.
pub async fn sync_with(
    engine: &Engine,
    source: &Source,
    connector: &dyn Connector,
) -> Result<SyncReport> {
    match sync_once(engine, source, Some(connector)).await? {
        SyncOutcome::Done(r) => Ok(r),
        SyncOutcome::AlreadyRunning => Err(anyhow!("source {} is already syncing", source.name)),
    }
}

async fn sync_once(
    engine: &Engine,
    source: &Source,
    connector: Option<&dyn Connector>,
) -> Result<SyncOutcome> {
    let owner = engine.node_id.as_str();
    if !engine.store.begin_sync(&source.id, owner, LEASE).await? {
        return Ok(SyncOutcome::AlreadyRunning);
    }
    let result = async {
        // Re-read: the cursor may have moved since the caller loaded the source.
        let current = engine
            .store
            .get_source_by_id(&source.id)
            .await?
            .ok_or_else(|| anyhow!("source {} was removed", source.id))?;
        match connector {
            Some(c) => run(engine, &current, c).await,
            None => {
                let built = connectors::build(&engine.resolve_source(&current).await?)?;
                run(engine, &current, built.as_ref()).await
            }
        }
    }
    .await;
    let error = result.as_ref().err().map(|e| format!("{e:#}"));
    engine
        .store
        .end_sync(&source.id, owner, error.as_deref())
        .await?;
    result.map(SyncOutcome::Done)
}

async fn run(engine: &Engine, source: &Source, connector: &dyn Connector) -> Result<SyncReport> {
    let mut cursor = source.cursor.clone();
    let mut report = SyncReport::default();
    // Guard against a connector that never says it is done.
    for _ in 0..10_000 {
        let batch = connector.next_batch(cursor.as_deref()).await?;
        report.batches += 1;
        report.merge(apply_events(engine, source, batch.events).await?);
        engine
            .store
            .save_cursor(&source.id, batch.cursor.as_deref())
            .await?;
        cursor = batch.cursor;
        if batch.more
            && !engine
                .store
                .renew_sync(&source.id, &engine.node_id, LEASE)
                .await?
        {
            return Err(anyhow!(
                "source {} lost its sync lease; another process took over",
                source.name
            ));
        }
        if !batch.more {
            return Ok(report);
        }
    }
    Err(anyhow!(
        "source {} returned too many batches in one run",
        source.name
    ))
}

/// Apply one batch of events to a source: people and groups first, then
/// documents, then deletions. The push API sends its events through here too.
pub async fn apply_events(
    engine: &Engine,
    source: &Source,
    events: Vec<Event>,
) -> Result<SyncReport> {
    let mut report = SyncReport::default();
    let mut upserts = Vec::new();
    let mut deletes = Vec::new();
    let mut retain: Option<HashSet<String>> = None;
    let mut ranges = Vec::new();
    for event in events {
        match event {
            Event::Upsert(d) => upserts.push(d),
            Event::Delete(id) => deletes.push(id),
            Event::Retain(ids) => retain = Some(ids.into_iter().collect()),
            Event::RetainRange { from, to, keep } => {
                ranges.push((from, to, keep.into_iter().collect::<HashSet<_>>()))
            }
            Event::Group { group, members } => {
                engine
                    .store
                    .replace_group_members(&source.tenant_id, &group, &members, &source.id)
                    .await?;
                report.groups += 1;
            }
            Event::Person { email, name } => {
                engine
                    .store
                    .upsert_principal(&source.tenant_id, &email, name.as_deref())
                    .await?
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
    for (from, to, keep) in ranges {
        report.deleted += engine
            .retain_range(source, &from, to.as_deref(), &keep)
            .await?;
    }
    if let Some(keep) = retain {
        report.deleted += engine.retain_documents(source, &keep).await?;
    }
    Ok(report)
}

/// Start a sync in the background. If another sync holds the source, this
/// does nothing; ask with `request_sync` instead to be sure a run follows.
pub fn spawn_sync(engine: Arc<Engine>, source: Source) {
    tokio::spawn(async move {
        run_logged(&engine, &source).await;
    });
}

/// Run until nobody has asked for another sync of this source.
async fn run_logged(engine: &Engine, source: &Source) {
    // A request that arrives during a run sets the flag again; honour a few.
    for _ in 0..3 {
        match sync_once(engine, source, None).await {
            Ok(SyncOutcome::Done(r)) => {
                tracing::info!(source = %source.name, indexed = r.indexed, deleted = r.deleted, "sync finished")
            }
            Ok(SyncOutcome::AlreadyRunning) => return,
            Err(e) => {
                tracing::warn!(source = %source.name, error = %format!("{e:#}"), "sync failed");
            }
        }
        match engine.store.get_source_by_id(&source.id).await {
            Ok(Some(s)) if s.sync_requested => continue,
            _ => return,
        }
    }
}

/// Ask for a sync as soon as possible (a webhook, the API). The request is
/// recorded in the store, so it is honoured even if this process is busy or
/// another process holds the source: the holder runs again when it ends, or
/// the scheduler picks it up.
pub async fn request_sync(engine: Arc<Engine>, source: Source) -> Result<()> {
    engine.store.request_sync(&source.id).await?;
    spawn_sync(engine, source);
    Ok(())
}

/// How often the scheduler looks for due sources.
const TICK: Duration = Duration::from_secs(30);

/// Start syncs for sources that are due or were asked for, and catch the
/// index up with the store, on every process. Leases keep a source to one
/// process at a time.
pub async fn scheduler(engine: Arc<Engine>) {
    let mut tick = tokio::time::interval(TICK);
    loop {
        tick.tick().await;
        match engine.store.due_sources(engine.sync_interval).await {
            Ok(sources) => {
                for s in sources {
                    spawn_sync(engine.clone(), s);
                }
            }
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), "scheduler could not list due sources")
            }
        }
    }
}
