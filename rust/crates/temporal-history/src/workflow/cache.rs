//! Workflow locks and cached execution contexts. A cache belongs to one shard
//! acquisition. Discard it when ownership changes, even for the same shard ID.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use temporal_common::locks::{Permit, Priority, PrioritySemaphore};
use temporal_common::metrics::Handler;
use temporal_persistence::manager::execution::ExecutionManager;
use temporal_persistence::types::{ArchetypeId, WorkflowKeyRequest};
use tokio::time::Instant;

use super::event_loader::EventLoader;
use super::mutable_state::{MutableState, Namespace, Settings, Shard};
use super::update::{LimitsFn, Registry, StoredUpdates};
use crate::error::{Error, Result};
use crate::tasks::WorkflowKey;

#[derive(Default)]
struct Context {
    state: Option<MutableState>,
    updates: Option<Registry>,
}

impl Drop for Context {
    fn drop(&mut self) {
        if let Some(state) = &mut self.state {
            state.remove_speculative_timeout_task();
        }
        if let Some(registry) = &self.updates {
            registry.clear();
        }
    }
}

struct Entry {
    lock: PrioritySemaphore,
    context: Mutex<Context>,
}

struct Slot {
    touched: Instant,
    entry: Arc<Entry>,
}

pub struct Cache {
    shard_id: i32,
    capacity: usize,
    ttl: Duration,
    slots: Mutex<HashMap<(ArchetypeId, WorkflowKey), Slot>>,
}

impl Cache {
    pub fn new(shard_id: i32, capacity: usize, ttl: Duration) -> Self {
        Self { shard_id, capacity, ttl, slots: Mutex::default() }
    }

    fn pin(&self, key: &(ArchetypeId, WorkflowKey)) -> Result<Arc<Entry>> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if let Some(slot) = slots.get_mut(key)
            && (Arc::strong_count(&slot.entry) > 1 || now.duration_since(slot.touched) < self.ttl)
        {
            slot.touched = now;
            return Ok(slot.entry.clone());
        }
        // Both holders and waiters pin the same entry, including while awaiting
        // the permit. Never create a second lock for a pinned run.
        let expired = slots.remove(key);
        let evicted = if slots.len() >= self.capacity {
            let victim = slots.iter()
                .filter(|(_, slot)| Arc::strong_count(&slot.entry) == 1)
                .min_by_key(|(_, slot)| slot.touched)
                .map(|(key, _)| key.clone())
                .ok_or_else(|| Error::unavailable("workflow cache is full"))?;
            slots.remove(&victim)
        } else {
            None
        };
        let entry = Arc::new(Entry { lock: PrioritySemaphore::new(1), context: Mutex::default() });
        slots.insert(key.clone(), Slot { touched: now, entry: entry.clone() });
        drop(slots);
        // Clearing registries can wake other requests.
        drop((expired, evicted));
        Ok(entry)
    }

    /// Resolve the current pointer under its own lock. Release it before
    /// taking the run lock, as in GetCurrentRunID.
    pub async fn acquire_run(&self, manager: &ExecutionManager, mut key: WorkflowKey, archetype: ArchetypeId, priority: Priority) -> Result<Lease> {
        if key.run_id.is_empty() {
            let pointer = self.acquire(key.clone(), archetype, priority).await?;
            key.run_id = manager.get_current_execution(&pointer.request).await?.run_id;
            pointer.release()?;
            if key.run_id.is_empty() {
                return Err(Error::internal("current execution has no run ID"));
            }
        } else if uuid::Uuid::parse_str(&key.run_id).is_err() {
            return Err(Error::invalid_argument("RunId is not valid UUID."));
        }
        self.acquire(key, archetype, priority).await
    }

    /// An empty run ID locks the current-execution pointer only.
    pub async fn acquire(&self, key: WorkflowKey, archetype: ArchetypeId, priority: Priority) -> Result<Lease> {
        if key.workflow_id.is_empty() {
            return Err(Error::invalid_argument("WorkflowId is not set on request."));
        }
        let identity = (archetype, key);
        let entry = self.pin(&identity)?;
        let permit = entry.lock.acquire(priority, 1).await?;
        let context = std::mem::take(&mut *entry.context.lock().unwrap_or_else(PoisonError::into_inner));
        let (archetype_id, key) = identity;
        Ok(Lease {
            request: WorkflowKeyRequest {
                shard_id: self.shard_id,
                namespace_id: key.namespace_id,
                workflow_id: key.workflow_id,
                run_id: key.run_id,
                archetype_id,
            },
            context, _permit: permit, entry,
        })
    }
}

/// Cancellation, errors and unwinding discard the context. Only an explicit
/// successful release may put it back, before handing the lock to a waiter.
#[must_use]
pub struct Lease {
    request: WorkflowKeyRequest,
    context: Context,
    _permit: Permit,
    entry: Arc<Entry>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Start {
    Ready,
    /// Persist the failed workflow task and begin another transaction before
    /// applying the caller's operation.
    FlushBeforeUse,
}

impl Lease {
    /// Install a newly persisted run or a record loaded under this lock.
    pub fn install(&mut self, state: MutableState) -> Result<()> {
        let key = state.workflow_key();
        if key.namespace_id != self.request.namespace_id || key.workflow_id != self.request.workflow_id
            || key.run_id != self.request.run_id || key.run_id.is_empty() {
            return Err(Error::internal("mutable state does not match the locked run"));
        }
        self.clear();
        self.context.state = Some(state);
        Ok(())
    }

    pub fn clear(&mut self) {
        self.context = Context::default();
    }

    pub async fn load(&mut self, manager: &ExecutionManager, shard: Arc<dyn Shard>, namespace: Arc<Namespace>, settings: Settings) -> Result<Start> {
        if self.request.run_id.is_empty() || namespace.id() != self.request.namespace_id {
            return Err(Error::invalid_argument("expected a concrete run in the locked namespace"));
        }
        if self.context.state.is_none() {
            let response = manager.get_workflow_execution(&self.request).await?;
            self.install(MutableState::from_record(
                shard, settings.clone(), namespace.clone(), response.state, response.db_record_version,
            )?)?;
        }
        let state = self.context.state.as_mut().expect("loaded");
        let flush = state.start_transaction(namespace, settings)?;
        if self.context.updates.as_ref().is_some_and(|r| r.failover_version() != state.current_version())
            && let Some(registry) = self.context.updates.take()
        {
            registry.clear();
        }
        Ok(if flush { Start::FlushBeforeUse } else { Start::Ready })
    }

    pub fn state(&mut self) -> Option<&mut MutableState> {
        self.context.state.as_mut()
    }

    pub fn with_updates(&mut self, events: &EventLoader, metrics: Handler, limits: LimitsFn) -> Option<(&mut MutableState, &Registry)> {
        let state = self.context.state.as_mut()?;
        let registry = self.context.updates.get_or_insert_with(|| Registry::new(
            &StoredUpdates { state, events }, state.namespace().name().to_owned(), metrics, limits,
        ));
        Some((state, registry))
    }

    pub fn release(mut self) -> Result<()> {
        if self.context.state.as_ref().is_some_and(MutableState::is_dirty) {
            return Err(Error::internal("Cache encountered dirty mutable state transaction"));
        }
        *self.entry.context.lock().unwrap_or_else(PoisonError::into_inner) = std::mem::take(&mut self.context);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn expiration_never_splits_a_lock() {
        let cache = Cache::new(1, 1, Duration::from_secs(1));
        let key = WorkflowKey::new("ns", "wf", "run");
        let first = cache.acquire(key.clone(), 1, Priority::Low).await.unwrap();
        let old = Arc::downgrade(&first.entry);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(cache.acquire(key.clone(), 2, Priority::High).await.is_err());
        assert!(tokio::time::timeout(Duration::from_secs(1), cache.acquire(key.clone(), 1, Priority::High)).await.is_err());
        first.release().unwrap();
        let second = cache.acquire(key, 1, Priority::High).await.unwrap();
        assert!(old.upgrade().is_none());
        second.release().unwrap();
    }

    #[tokio::test]
    async fn current_pointer_and_concrete_run_lock_independently() {
        let cache = Cache::new(1, 2, Duration::from_secs(60));
        let key = WorkflowKey::new("ns", "wf", "run");
        let current = cache.acquire(WorkflowKey::new("ns", "wf", ""), 1, Priority::High).await.unwrap();
        let run = cache.acquire(key.clone(), 1, Priority::Low).await.unwrap();
        let old = Arc::downgrade(&run.entry);
        drop(run);
        let other = cache.acquire(key, 2, Priority::High).await.unwrap();
        assert!(old.upgrade().is_none());
        other.release().unwrap();
        current.release().unwrap();
    }
}
