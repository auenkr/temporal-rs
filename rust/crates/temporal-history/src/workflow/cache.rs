//! Workflow locks and cached execution contexts. A cache belongs to one shard
//! acquisition. Discard it when ownership changes, even for the same shard ID.

use crate::time::Duration;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use temporal_common::cache::{Lru, Options};
use temporal_common::clock::{RealTimeSource, TimeSource};

use crate::shard::ShardContext;
use temporal_common::enums::GoEnum;
use temporal_common::locks::{Permit, Priority, PrioritySemaphore};
use temporal_common::metrics::{Handler, defs, tags};
use temporal_persistence::manager::execution::{
    CreateWorkflowExecutionRequest, UpdateWorkflowExecutionRequest,
};
use temporal_persistence::types::{ArchetypeId, WorkflowKeyRequest};
use temporal_persistence::types::{CreateWorkflowMode, UpdateWorkflowMode};

use super::event_loader::EventLoader;
use super::mutable_state::{MutableState, Settings, TransactionPolicy};
use super::update::{LimitsFn, Registry, StoredUpdates};
use crate::error::{Error, Result};
use crate::tasks::WorkflowKey;

#[derive(Default)]
struct Context {
    pages: Option<super::completion_pages::Pages>,
    // Leases move through nested async calls. Allocate once per loaded run so
    // each suspended caller stores a pointer instead of the whole mutable state.
    state: Option<Box<MutableState>>,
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
    key_size: i64,
    size: AtomicI64,
}

type Identity = (ArchetypeId, WorkflowKey);
type Entries = Lru<Identity, Arc<Entry>>;

// Created before waiting for a permit so cancellation unpins even a waiter.
struct Pin {
    entries: Arc<Entries>,
    key: Identity,
}

impl Drop for Pin {
    fn drop(&mut self) {
        self.entries.release(&self.key);
    }
}

type HeartbeatNotifier = Arc<dyn Fn(&MutableState, &str) + Send + Sync>;

fn record_input(metrics: &Handler, state: &MutableState, event: &str, first: bool) {
    let tags = [
        tags::operation(defs::names::WORKFLOW_CONTEXT_SCOPE),
        tags::namespace(state.namespace().name()),
        tags::event_type(event),
    ];
    defs::WORKFLOW_HEARTBEAT_NOTIFICATION_BUFFERED_INPUT
        .with(metrics)
        .record_with(1, &tags);
    if first {
        defs::WORKFLOW_HEARTBEAT_NOTIFICATION_ESTIMATED_FIRST_BUFFERED_INPUT
            .with(metrics)
            .record_with(1, &tags);
    }
}

pub struct Cache {
    heartbeat: Option<HeartbeatNotifier>,
    pub(crate) notifier: crate::events::Notifier,
    shard_id: i32,
    entries: Arc<Entries>,
}

impl Cache {
    pub fn with_heartbeat_notifier(
        mut self,
        notify: impl Fn(&MutableState, &str) + Send + Sync + 'static,
    ) -> Self {
        self.heartbeat = Some(Arc::new(notify));
        self
    }

    pub fn new(shard_id: i32, capacity: i64, ttl: Duration) -> Self {
        Self::with_options(
            shard_id,
            capacity,
            ttl,
            false,
            Arc::new(RealTimeSource),
            Handler::noop(),
        )
    }

    pub fn with_options(
        shard_id: i32,
        capacity: i64,
        ttl: Duration,
        bytes: bool,
        time_source: Arc<dyn TimeSource>,
        metrics: Handler,
    ) -> Self {
        // A disabled LRU would give concurrent callers different locks.
        assert!(capacity > 0);
        let options = Options::<Arc<Entry>> {
            ttl,
            pin: true,
            time_source,
            metrics,
            size: if bytes {
                |entry| entry.size.load(Ordering::Relaxed)
            } else {
                |_| 1
            },
            ..Options::default()
        };
        Self {
            heartbeat: None,
            notifier: Default::default(),
            shard_id,
            entries: Arc::new(Lru::new(capacity, options)),
        }
    }

    pub(crate) async fn current_run_id(
        &self,
        shard: &dyn ShardContext,
        key: WorkflowKey,
        archetype: ArchetypeId,
        priority: Priority,
    ) -> Result<String> {
        let pointer = self.acquire(key, archetype, priority).await?;
        let id = shard
            .get_current_execution(pointer.request.clone())
            .await?
            .run_id;
        pointer.release()?;
        Ok(id)
    }

    /// Resolve the current pointer under its own lock. Release it before
    /// taking the run lock, as in GetCurrentRunID.
    pub async fn acquire_run(
        &self,
        shard: &dyn ShardContext,
        mut key: WorkflowKey,
        archetype: ArchetypeId,
        priority: Priority,
    ) -> Result<Lease> {
        if key.run_id.is_empty() {
            key.run_id = self
                .current_run_id(shard, key.clone(), archetype, priority)
                .await?;
            if key.run_id.is_empty() {
                return Err(Error::internal("current execution has no run ID"));
            }
        } else if uuid::Uuid::parse_str(&key.run_id).is_err() {
            return Err(Error::invalid_argument("RunId is not valid UUID."));
        }
        self.acquire(key, archetype, priority).await
    }

    /// An empty run ID locks the current-execution pointer only.
    pub async fn acquire(
        &self,
        key: WorkflowKey,
        archetype: ArchetypeId,
        priority: Priority,
    ) -> Result<Lease> {
        if key.workflow_id.is_empty() {
            return Err(Error::invalid_argument("WorkflowId is not set on request."));
        }
        let archetype = match archetype {
            temporal_persistence::types::UNSPECIFIED_ARCHETYPE_ID => {
                temporal_persistence::types::workflow_archetype_id()
            }
            id => id,
        };
        let identity = (archetype, key);
        let entry = if let Some(entry) = self.entries.get(&identity) {
            entry
        } else {
            let key = &identity.1;
            let key_size =
                (key.namespace_id.len() + key.workflow_id.len() + key.run_id.len()) as i64;
            self.entries.put_if_absent(
                identity.clone(),
                Arc::new(Entry {
                    lock: PrioritySemaphore::new(1),
                    context: Mutex::default(),
                    key_size,
                    size: AtomicI64::new(key_size),
                }),
            )?
        };
        let pin = Pin {
            entries: self.entries.clone(),
            key: identity.clone(),
        };
        let permit = entry.lock.acquire(priority, 1).await?;
        let context =
            std::mem::take(&mut *entry.context.lock().unwrap_or_else(PoisonError::into_inner));
        let (archetype_id, key) = identity;
        Ok(Lease {
            heartbeat: self.heartbeat.clone(),
            notify_update: false,
            admitted_update: None,
            notifier: self.notifier.clone(),
            request: WorkflowKeyRequest {
                shard_id: self.shard_id,
                namespace_id: key.namespace_id,
                workflow_id: key.workflow_id,
                run_id: key.run_id,
                archetype_id,
            },
            context,
            _permit: permit,
            entry,
            _pin: pin,
        })
    }
}

/// Cancellation, errors and unwinding discard the context. Only an explicit
/// successful release may put it back, before handing the lock to a waiter.
#[must_use]
pub struct Lease {
    heartbeat: Option<HeartbeatNotifier>,
    notify_update: bool,
    admitted_update: Option<Handler>,
    notifier: crate::events::Notifier,
    request: WorkflowKeyRequest,
    context: Context,
    _permit: Permit,
    entry: Arc<Entry>,
    _pin: Pin,
}

impl Drop for Lease {
    fn drop(&mut self) {
        // The context slot is empty on cancellation. On success release()
        // restored it. Publish the size before the next owner gets the permit.
        let context = self
            .entry
            .context
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let size = self.entry.key_size
            + context
                .state
                .as_deref()
                .map_or(0, MutableState::approximate_persisted_size)
            + context.updates.as_ref().map_or(0, Registry::size) as i64;
        self.entry.size.store(size, Ordering::Relaxed);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Start {
    Ready,
    /// Persist the failed workflow task and begin another transaction before
    /// applying the caller's operation.
    FlushBeforeUse,
}

/// Effects are rolled back if closing, writing or waiting for a write fails.
#[derive(Default)]
pub struct WriteEffects(pub crate::effect::Buffer);

impl Drop for WriteEffects {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub enum Write {
    Create {
        mode: CreateWorkflowMode,
        previous_run_id: String,
        previous_last_write_version: i64,
        check_run_already_exists: bool,
    },
    Update(UpdateWorkflowMode),
    /// Close the locked run and install its successor under one current-run CAS.
    ContinueAsNew(Box<MutableState>),
    Replace(Box<Lease>),
    /// Terminate the local loser actively and install the replicated winner passively.
    ReplaceWithReplica(Box<Lease>),
}

impl Lease {
    pub(crate) fn lookup(&self) -> WorkflowKeyRequest {
        self.request.clone()
    }

    /// Consume the lease so even a cancelled write cannot cache the closed,
    /// potentially uncommitted transaction. The shard fences and assigns keys.
    pub async fn persist(
        mut self,
        shard: &dyn ShardContext,
        write: Write,
        policy: TransactionPolicy,
        principal: Option<&temporal_proto::temporal::api::common::v1::Principal>,
        mut effects: WriteEffects,
    ) -> Result<Self> {
        let shard_id = self.request.shard_id;
        let archetype_id = self.request.archetype_id;
        if shard_id != shard.shard_id() {
            return Err(Error::internal("wrong shard for workflow write"));
        }
        let state = self
            .context
            .state
            .as_deref_mut()
            .ok_or_else(|| Error::internal("no mutable state to persist"))?;
        let mut added = 0;
        let written = match write {
            Write::Create {
                mode,
                previous_run_id,
                previous_last_write_version,
                check_run_already_exists,
            } => {
                let (snapshot, events) = state.close_transaction_as_snapshot(policy, principal)?;
                shard
                    .create_workflow_execution(CreateWorkflowExecutionRequest {
                        shard_id,
                        range_id: 0,
                        archetype_id,
                        mode,
                        previous_run_id,
                        previous_last_write_version,
                        check_run_already_exists,
                        new_workflow_snapshot: snapshot,
                        new_workflow_events: events,
                    })
                    .await?
            }
            mut update => {
                let successor_policy = if matches!(update, Write::ReplaceWithReplica(_)) {
                    TransactionPolicy::Passive
                } else {
                    policy
                };
                let successor = match &mut update {
                    Write::ContinueAsNew(next) => Some(next.as_mut()),
                    Write::Replace(lease) | Write::ReplaceWithReplica(lease) => {
                        Some(lease.state().expect("installed successor"))
                    }
                    _ => None,
                };
                let (mode, next, next_events) = match successor {
                    Some(next) => {
                        let old = state.workflow_key();
                        let key = next.workflow_key();
                        if old.namespace_id != key.namespace_id
                            || old.workflow_id != key.workflow_id
                            || old.run_id == key.run_id
                            || key.run_id.is_empty()
                            || state.is_running()
                            || !next.is_running()
                        {
                            return Err(Error::internal("invalid workflow continuation"));
                        }
                        let (snapshot, events) =
                            next.close_transaction_as_snapshot(successor_policy, principal)?;
                        (UpdateWorkflowMode::UpdateCurrent, Some(snapshot), events)
                    }
                    None => match update {
                        Write::Update(mode) => (mode, None, Vec::new()),
                        _ => unreachable!(),
                    },
                };
                let (mutation, events) = state.close_transaction_as_mutation(policy, principal)?;
                added = mutation.new_buffered_events.len();
                let result = shard
                    .update_workflow_execution(UpdateWorkflowExecutionRequest {
                        shard_id,
                        range_id: 0,
                        archetype_id,
                        mode,
                        check_run_already_exists: false,
                        update_workflow_mutation: mutation,
                        update_workflow_events: events,
                        new_workflow_snapshot: next,
                        new_workflow_events: next_events,
                    })
                    .await?;
                if let Write::Replace(mut lease) | Write::ReplaceWithReplica(mut lease) = update {
                    let written = result
                        .new
                        .ok_or_else(|| Error::internal("missing successor write"))?;
                    lease
                        .state()
                        .expect("installed successor")
                        .record_write(&written);
                    lease.notify();
                    lease.release()?;
                }
                result.updated
            }
        };
        state.record_write(&written);
        effects.0.apply();
        if policy == TransactionPolicy::Active && added > 0 && state.has_started_workflow_task() {
            let first = !self.notify_update
                && state.first_heartbeat_input_is_new(added)
                && !self.context.updates.as_ref().is_some_and(|updates| {
                    updates.failover_version() == state.current_version()
                        && updates.has_outgoing_messages(false)
                });
            let mut trigger = None;
            for (index, kind) in state.new_heartbeat_inputs(added).enumerate() {
                let event = kind.go_name();
                record_input(
                    &shard.services().metrics,
                    state,
                    &event,
                    first && index == 0,
                );
                if first && index == 0 {
                    trigger = Some(event);
                }
            }
            if let (Some(notify), Some(event)) = (&self.heartbeat, trigger) {
                notify(state, &event);
            }
        }
        self.notify();
        Ok(self)
    }

    /// Wakes the callers that wait for events of the run, after a write.
    pub(crate) fn notify(&self) {
        let Some(state) = &self.context.state else {
            return;
        };
        let workflow = state.workflow_key();
        if self.notifier.has_subscribers(&workflow) {
            let info = state.execution_info();
            self.notifier.notify(crate::events::Notification {
                workflow,
                last_first_event_id: info.last_first_event_id,
                last_first_event_txn_id: info.last_first_event_txn_id,
                next_event_id: state.next_event_id(),
                previous_started_event_id: info.last_completed_workflow_task_started_event_id,
                workflow_state: state.execution_state().state(),
                workflow_status: state.execution_state().status(),
                version_histories: info.version_histories.clone(),
                transition_history: info.transition_history.clone(),
            });
        }
    }

    /// Install a newly persisted run or a record loaded under this lock.
    pub fn install(&mut self, state: MutableState) -> Result<()> {
        let key = state.workflow_key();
        if key.namespace_id != self.request.namespace_id
            || key.workflow_id != self.request.workflow_id
            || key.run_id != self.request.run_id
            || key.run_id.is_empty()
        {
            return Err(Error::internal(
                "mutable state does not match the locked run",
            ));
        }
        self.clear();
        self.context.state = Some(Box::new(state));
        Ok(())
    }

    pub(crate) fn locked_run(&self) -> &WorkflowKeyRequest {
        &self.request
    }

    pub fn clear(&mut self) {
        self.context = Context::default();
    }

    /// Like Go LoadMutableState, persist a workflow task ended by failover
    /// before returning control to the caller. The second begin must be clean.
    pub async fn load_ready(
        mut self,
        shard: Arc<dyn ShardContext>,
        settings: Settings,
    ) -> Result<Self> {
        if self.load(shard.clone(), settings.clone()).await? == Start::FlushBeforeUse {
            self = self
                .persist(
                    shard.as_ref(),
                    Write::Update(UpdateWorkflowMode::UpdateCurrent),
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?;
            if self.load(shard, settings).await? == Start::FlushBeforeUse {
                return Err(Error::internal(
                    "workflow still requires a flush after failover",
                ));
            }
        }
        Ok(self)
    }

    pub(crate) async fn load(
        &mut self,
        shard: Arc<dyn ShardContext>,
        settings: Settings,
    ) -> Result<Start> {
        if self.request.run_id.is_empty() || self.request.shard_id != shard.shard_id() {
            return Err(Error::invalid_argument(
                "expected a concrete run in the locked namespace",
            ));
        }
        let namespace = shard
            .services()
            .namespaces
            .by_id(&self.request.namespace_id)
            .await?;
        if self.context.state.is_none() {
            let response = shard.get_workflow_execution(self.request.clone()).await?;
            self.install(MutableState::from_record(
                shard,
                settings.clone(),
                namespace.clone(),
                response.state,
                response.db_record_version,
            )?)?;
        }
        let state = self.context.state.as_deref_mut().expect("loaded");
        let flush = state.start_transaction(namespace, settings)?;
        if self
            .context
            .updates
            .as_ref()
            .is_some_and(|r| r.failover_version() != state.current_version())
            && let Some(registry) = self.context.updates.take()
        {
            registry.clear();
        }
        Ok(if flush {
            Start::FlushBeforeUse
        } else {
            Start::Ready
        })
    }

    pub(crate) fn completion_pages(&mut self) -> &mut Option<super::completion_pages::Pages> {
        &mut self.context.pages
    }

    pub fn state(&mut self) -> Option<&mut MutableState> {
        self.context.state.as_deref_mut()
    }

    pub fn with_updates(
        &mut self,
        events: &EventLoader,
        metrics: Handler,
        limits: LimitsFn,
    ) -> Option<(&mut MutableState, &Registry)> {
        let state = self.context.state.as_deref_mut()?;
        let registry = self.context.updates.get_or_insert_with(|| {
            Registry::new(
                &StoredUpdates { state, events },
                state.namespace().name().to_owned(),
                metrics,
                limits,
            )
        });
        Some((state, registry))
    }

    pub(crate) fn admitted_update(&mut self, metrics: Handler, first: bool) {
        self.admitted_update = Some(metrics);
        self.notify_update |= first;
    }

    pub fn release(mut self) -> Result<()> {
        if let Some(pages) = &self.context.pages
            && !self.context.state.as_ref().is_some_and(|state| {
                state
                    .started_workflow_task()
                    .is_some_and(|task| pages.matches(&task))
            })
        {
            self.context.pages = None;
        }
        if self
            .context
            .state
            .as_deref()
            .is_some_and(MutableState::is_dirty)
        {
            return Err(Error::internal(
                "Cache encountered dirty mutable state transaction",
            ));
        }
        if let (Some(metrics), Some(state)) = (&self.admitted_update, &self.context.state)
            && state.has_started_workflow_task()
        {
            record_input(metrics, state, "UpdateAdmitted", self.notify_update);
            if self.notify_update
                && let Some(notify) = &self.heartbeat
            {
                notify(state, "UpdateAdmitted");
            }
        }
        *self
            .entry
            .context
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = std::mem::take(&mut self.context);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn unspecified_archetype_locks_the_workflow() {
        let cache = Cache::new(1, 2, Duration::HOUR);
        let key = WorkflowKey::new("ns", "wf", "run");
        let first = cache.acquire(key.clone(), 0, Priority::High).await.unwrap();
        let second = cache.acquire(
            key,
            temporal_persistence::types::workflow_archetype_id(),
            Priority::High,
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), second)
                .await
                .is_err()
        );
        first.release().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn expiration_never_splits_a_lock() {
        let clock = Arc::new(temporal_common::clock::EventTimeSource::new());
        let cache = Cache::with_options(
            1,
            1,
            Duration::SECOND,
            false,
            clock.clone(),
            Handler::noop(),
        );
        let key = WorkflowKey::new("ns", "wf", "run");
        let first = cache.acquire(key.clone(), 1, Priority::Low).await.unwrap();
        let old = Arc::downgrade(&first.entry);
        clock.advance(Duration::from_secs(2));
        assert!(cache.acquire(key.clone(), 2, Priority::High).await.is_err());
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                cache.acquire(key.clone(), 1, Priority::High)
            )
            .await
            .is_err()
        );
        first.release().unwrap();
        let second = cache.acquire(key, 1, Priority::High).await.unwrap();
        assert!(old.upgrade().is_none());
        second.release().unwrap();
    }

    #[tokio::test]
    async fn current_pointer_and_concrete_run_lock_independently() {
        let cache = Cache::new(1, 2, Duration::from_secs(60));
        let key = WorkflowKey::new("ns", "wf", "run");
        let current = cache
            .acquire(WorkflowKey::new("ns", "wf", ""), 1, Priority::High)
            .await
            .unwrap();
        let run = cache.acquire(key.clone(), 1, Priority::Low).await.unwrap();
        let old = Arc::downgrade(&run.entry);
        drop(run);
        let other = cache.acquire(key, 2, Priority::High).await.unwrap();
        assert!(old.upgrade().is_none());
        other.release().unwrap();
        current.release().unwrap();
    }
}
