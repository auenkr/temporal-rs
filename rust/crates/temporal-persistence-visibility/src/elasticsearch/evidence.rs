//! What is known about the workflow of a delayed write, apart from its Elasticsearch document.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use async_trait::async_trait;
use serde_json::Value;
use temporal_persistence::Result;
use temporal_persistence_visibility_manager::VisibilityManager;
use temporal_searchattribute::sadefs as field;
use tokio::time::Instant;

use super::{BulkRequest, Debt, Rewrite};

/// The exact run that a write is about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Run {
    pub shard_id: i32,
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    /// The period in which this process has owned the shard, since before the write.
    pub ownership: String,
}

impl Run {
    fn of(request: &BulkRequest, executions: &dyn Executions) -> Option<Self> {
        let document = request.document.as_ref()?;
        let text = |name| {
            document
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        let (shard_id, _) = request.acknowledgement_key.split_once('~')?;
        let shard_id = shard_id.parse().ok()?;
        Some(Self {
            shard_id,
            namespace_id: text(field::NAMESPACE_ID)?,
            workflow_id: text(field::WORKFLOW_ID)?,
            run_id: text(field::RUN_ID)?,
            ownership: executions.ownership(shard_id)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Existence {
    /// The workflow exists, and its shard has not had another owner since the write. So every
    /// deletion of its record went through this process.
    Proven,
    /// The workflow is gone, or another owner may have deleted its record.
    Unproven,
    /// There was no answer. Ask again.
    Unknown,
}

/// The workflows in the database of History. Nothing here writes to them.
#[async_trait]
pub trait Executions: Send + Sync + 'static {
    /// A name for the current, uninterrupted ownership of a shard. No other one has the same.
    fn ownership(&self, shard_id: i32) -> Option<String>;

    /// One answer for each run, before the deadline.
    async fn existence(&self, runs: &[Run], deadline: Instant) -> Vec<Existence>;

    /// Reads the run and writes its current record to this store, with the version of the debt.
    async fn rewrite(&self, debt: &Debt, store: &dyn VisibilityManager) -> Result<Rewrite>;
}

#[derive(Default)]
struct Outstanding {
    writes: usize,
    /// The version of the newest of these writes.
    newest: i64,
    /// The latest deletion since the first of these writes.
    deleted: i64,
}

/// The deletions that overtook a write of this processor. It remembers them for as long as it has
/// such a write, whatever the store forgets, and nothing else.
#[derive(Default)]
pub(super) struct Deletions(Mutex<HashMap<String, Outstanding>>);

impl Deletions {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Outstanding>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// The newest write of this document that the processor has.
    pub fn outstanding(&self, id: &str) -> Option<i64> {
        self.lock().get(id).map(|entry| entry.newest)
    }

    fn record(&self, id: &str, version: i64) {
        if let Some(entry) = self.lock().get_mut(id) {
            entry.deleted = entry.deleted.max(version);
        }
    }
}

/// Counts a write among the outstanding ones of its document.
struct Claim {
    deletions: Arc<Deletions>,
    id: String,
    version: i64,
}

impl Claim {
    fn is_superseded(&self) -> bool {
        let outstanding = self.deletions.lock();
        let entry = outstanding.get(&self.id);
        entry.is_some_and(|entry| entry.deleted > self.version)
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut outstanding = self.deletions.lock();
        if let Some(entry) = outstanding.get_mut(&self.id) {
            entry.writes -= 1;
            if entry.writes == 0 {
                outstanding.remove(&self.id);
            }
        }
    }
}

/// What a worker knows about one of its requests. Deletions need nothing of it.
pub(super) struct Note {
    /// Since when the workflow is known to exist.
    pub confirmed: Instant,
    pub run: Option<Run>,
    claim: Option<Claim>,
}

impl Note {
    /// Call this for every request when it comes in, before it can reach the store.
    pub fn new(
        request: &BulkRequest,
        confirmed: Instant,
        deletions: &Arc<Deletions>,
        executions: Option<&dyn Executions>,
    ) -> Self {
        let claim = if request.document.is_some() {
            let id = request.id.clone();
            let mut outstanding = deletions.lock();
            let entry = outstanding.entry(id.clone()).or_default();
            entry.writes += 1;
            entry.newest = entry.newest.max(request.version);
            drop(outstanding);
            Some(Claim {
                deletions: deletions.clone(),
                id,
                version: request.version,
            })
        } else {
            deletions.record(&request.id, request.version);
            None
        };
        Self {
            confirmed,
            run: executions.and_then(|executions| Run::of(request, executions)),
            claim,
        }
    }

    pub fn is_superseded(&self) -> bool {
        self.claim.as_ref().is_some_and(Claim::is_superseded)
    }
}
