//! Partition admission and ownership in Go's matching_engine.go.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::tqid::{Partition, PartitionKey};
use temporal_namespace::{Lookup, Namespace, Registry};
use temporal_persistence::manager::metadata::{MISSING_INDEXED_NAMESPACE, NAMESPACE_ID_QUERY};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use crate::error::{Error, ErrorKind, Result};
use crate::lock;
use crate::unload::UnloadCause;
use crate::user_data::task_queue_closed;

// Go's getNamespaceByIDPersistence hides failed cold ID queries as well as
// split renames. Only translate those errors here, before queue initialization.
// Keep this translation outside the registry so History sees the storage error
// and a subsequent read can recover immediately without a negative cache entry.
fn admission_error(id: &str, error: Error) -> Error {
    match (error.kind(), error.message()) {
        (ErrorKind::Unavailable, MISSING_INDEXED_NAMESPACE) => Error::namespace_not_found(id),
        (ErrorKind::Unavailable, message) if message.starts_with(NAMESPACE_ID_QUERY) => {
            Error::namespace_not_found(id)
        }
        _ => error,
    }
}

/// Starting and stopping signal background work. Only initialization waits for I/O.
#[async_trait]
pub trait ManagedPartition: Send + Sync {
    fn partition(&self) -> &Partition;
    /// Called under the map lock before publication. Must not reenter the engine.
    fn start(&self);
    async fn initialized(&self) -> Result<()>;
    fn stop(&self, cause: UnloadCause);
}

struct State<P> {
    partitions: HashMap<PartitionKey, Arc<P>>,
    sessions: HashMap<String, HashSet<PartitionKey>>,
    closed: bool,
}

/// One map per matching process. A stale unload callback cannot remove a replacement owner.
pub struct PartitionEngine<P> {
    state: Mutex<State<P>>,
    namespaces: Arc<Registry>,
    member_count: Box<dyn Fn() -> usize + Send + Sync>,
    session_limit: Box<dyn Fn() -> i64 + Send + Sync>,
}

impl<P: ManagedPartition> PartitionEngine<P> {
    pub fn new(
        namespaces: Arc<Registry>,
        member_count: impl Fn() -> usize + Send + Sync + 'static,
        session_limit: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            state: Mutex::new(State {
                partitions: HashMap::new(),
                sessions: HashMap::new(),
                closed: false,
            }),
            namespaces,
            member_count: Box::new(member_count),
            session_limit: Box::new(session_limit),
        }
    }

    pub fn estimated_sessions(&self, namespace_id: &str) -> i64 {
        let state = lock(&self.state);
        let local = state.sessions.get(namespace_id).map_or(0, HashSet::len);
        (local * (self.member_count)()) as i64
    }

    /// Clone handles before consulting membership so routing cannot block publication.
    pub fn loaded(&self) -> Vec<Arc<P>> {
        lock(&self.state).partitions.values().cloned().collect()
    }

    pub fn lookup(&self, partition: &Partition) -> Option<Arc<P>> {
        lock(&self.state).partitions.get(&partition.key()).cloned()
    }

    pub(crate) fn poll_ended_by_shutdown(&self, error: &Error) -> bool {
        lock(&self.state).closed && *error == task_queue_closed()
    }

    /// Factory must not block or call back into the engine. A cache miss is resolved before
    /// taking the lock, then checked again under it to see failovers observed by callbacks.
    pub async fn load(
        &self,
        partition: &Partition,
        single_session: bool,
        build: impl FnOnce(Arc<Namespace>) -> Result<Arc<P>>,
    ) -> Result<(Arc<P>, bool)> {
        let id = partition.namespace_id();
        let key = partition.key();
        if self.lookup(partition).is_none() {
            self.namespaces
                .by_id(id)
                .await
                .map_err(|error| admission_error(id, error))?;
        }
        let (manager, created) = {
            let mut state = lock(&self.state);
            if state.closed {
                return Err(task_queue_closed());
            }
            let existing = state.partitions.get(&key).cloned();
            if single_session {
                let actual = existing.as_ref().map_or(partition, |p| p.partition());
                if actual.sticky_name().is_none() {
                    return Err(Error::invalid_argument(
                        "single-session poll requires a sticky task queue partition",
                    ));
                }
                let sessions = state.sessions.get(id);
                if !sessions.is_some_and(|s| s.contains(&key)) {
                    let limit = (self.session_limit)();
                    if limit > 0
                        && sessions.map_or(0, HashSet::len)
                            >= limit as usize / (self.member_count)().max(1)
                    {
                        return Err(Error::resource_exhausted(
                            ResourceExhaustedCause::ConcurrentLimit,
                            ResourceExhaustedScope::Namespace,
                            "This matching node has reached its share of the namespace's single-session sticky partition limit.",
                        ));
                    }
                }
            }
            let created = existing.is_none();
            let manager = match existing {
                Some(manager) => manager,
                None => {
                    let namespace = self
                        .namespaces
                        .cached(Lookup::Id(id))
                        .ok_or_else(|| Error::namespace_not_found(id))?;
                    let manager = build(namespace)?;
                    manager.start();
                    state.partitions.insert(key.clone(), manager.clone());
                    manager
                }
            };
            if single_session {
                state.sessions.entry(id.to_owned()).or_default().insert(key);
            }
            (manager, created)
        };
        if let Err(error) = manager.initialized().await {
            self.unload(partition, Some(&manager), UnloadCause::InitError);
            return Err(error);
        }
        Ok((manager, created))
    }

    pub fn unload(
        &self,
        partition: &Partition,
        expected: Option<&Arc<P>>,
        cause: UnloadCause,
    ) -> bool {
        let manager = {
            let mut state = lock(&self.state);
            let key = partition.key();
            let Some(current) = state.partitions.get(&key) else {
                return false;
            };
            if expected.is_some_and(|owner| !Arc::ptr_eq(owner, current)) {
                return false;
            }
            let id = partition.namespace_id();
            if let Some(sessions) = state.sessions.get_mut(id) {
                sessions.remove(&key);
                if sessions.is_empty() {
                    state.sessions.remove(id);
                }
            }
            state.partitions.remove(&key).unwrap()
        };
        manager.stop(cause);
        true
    }

    /// Recheck ownership after the membership propagation delay. Lookup errors keep the lease.
    pub fn reconcile(
        &self,
        owner: &Arc<P>,
        local: &str,
        route: impl FnOnce(&Partition) -> Result<String>,
    ) -> bool {
        let partition = owner.partition();
        route(partition).is_ok_and(|address| address != local)
            && self.unload(partition, Some(owner), UnloadCause::Membership)
    }

    pub fn shutdown(&self) {
        let partitions = {
            let mut state = lock(&self.state);
            state.closed = true;
            state.sessions.clear();
            std::mem::take(&mut state.partitions)
        };
        for manager in partitions.into_values() {
            manager.stop(UnloadCause::ShuttingDown);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_common::tqid::TaskQueueFamily;
    use temporal_proto::temporal::api::enums::v1::TaskQueueType;

    #[test]
    fn only_index_failures_change_admission_status() {
        assert_eq!(
            admission_error("id", Error::unavailable(MISSING_INDEXED_NAMESPACE)),
            Error::namespace_not_found("id")
        );
        let failure = format!("{NAMESPACE_ID_QUERY}unavailable replicas");
        assert_eq!(
            admission_error("id", Error::unavailable(failure.clone())),
            Error::namespace_not_found("id")
        );
        for error in [
            Error::invalid_argument(failure),
            Error::unavailable("GetTaskQueueData: unavailable replicas"),
            Error::unavailable("namespace index mismatch"),
            Error::unavailable("storage offline"),
            Error::invalid_argument(MISSING_INDEXED_NAMESPACE),
        ] {
            assert_eq!(admission_error("id", error.clone()), error);
        }
    }

    #[derive(Debug)]
    struct Manager {
        partition: Partition,
        fail: bool,
        stops: Mutex<Vec<UnloadCause>>,
    }

    impl Manager {
        fn new(partition: &Partition, fail: bool) -> Arc<Self> {
            Arc::new(Self {
                partition: partition.clone(),
                fail,
                stops: Mutex::default(),
            })
        }
    }

    #[async_trait]
    impl ManagedPartition for Manager {
        fn partition(&self) -> &Partition {
            &self.partition
        }
        fn start(&self) {}
        async fn initialized(&self) -> Result<()> {
            tokio::task::yield_now().await;
            if self.fail {
                Err(task_queue_closed())
            } else {
                Ok(())
            }
        }
        fn stop(&self, cause: UnloadCause) {
            lock(&self.stops).push(cause);
        }
    }

    #[tokio::test]
    async fn one_owner_across_concurrent_loads_and_stale_callbacks() {
        let engine = PartitionEngine::new(crate::testing::namespaces(), || 2, || 2);
        let queue =
            TaskQueueFamily::unchecked("active", "orders").task_queue(TaskQueueType::Workflow);
        let p = queue.sticky_partition("worker");
        let load = || engine.load(&p, true, |_| Ok(Manager::new(&p, false)));
        let (one, two) = tokio::join!(load(), load());
        let (owner, first) = one.unwrap();
        let (same, second) = two.unwrap();
        assert_ne!(first, second);
        assert!(Arc::ptr_eq(&owner, &same));
        assert_eq!(engine.estimated_sessions("active"), 2);
        let other = queue.sticky_partition("other");
        let blocked = engine.load(&other, true, |_| panic!("over limit")).await;
        assert_eq!(blocked.unwrap_err().code(), tonic::Code::ResourceExhausted);
        assert!(!engine.reconcile(&owner, "local", |_| Err(task_queue_closed())));
        assert!(!engine.reconcile(&owner, "local", |_| Ok("local".into())));
        assert!(engine.reconcile(&owner, "local", |_| Ok("remote".into())));
        assert_eq!(*lock(&owner.stops), [UnloadCause::Membership]);
        assert_eq!(engine.estimated_sessions("active"), 0);
        let (replacement, _) = load().await.unwrap();
        assert_eq!(engine.loaded().len(), 1);
        assert!(!engine.reconcile(&owner, "local", |_| Ok("remote".into())));
        assert!(!engine.unload(&p, Some(&owner), UnloadCause::Conflict));
        engine.shutdown();
        assert_eq!(*lock(&replacement.stops), [UnloadCause::ShuttingDown]);
        let error = load().await.unwrap_err();
        assert_eq!(error, task_queue_closed());
        assert!(engine.poll_ended_by_shutdown(&error));
        assert!(!engine.poll_ended_by_shutdown(&Error::unavailable("storage offline")));
    }

    #[tokio::test]
    async fn failures_release_single_session_admission() {
        let engine = PartitionEngine::new(crate::testing::namespaces(), || 0, || 1);
        let queue =
            TaskQueueFamily::unchecked("active", "orders").task_queue(TaskQueueType::Workflow);
        let p = queue.sticky_partition("worker");
        let fail = Manager::new(&p, true);
        let error = engine
            .load(&p, true, |_| Ok(fail.clone()))
            .await
            .unwrap_err();
        assert!(!engine.poll_ended_by_shutdown(&error));
        assert_eq!(*lock(&fail.stops), [UnloadCause::InitError]);
        assert!(engine.lookup(&p).is_none());
        let other = queue.sticky_partition("other");
        assert!(
            engine
                .load(&other, true, |_| Err(task_queue_closed()))
                .await
                .is_err()
        );
        assert!(
            engine
                .load(&p, true, |_| Ok(Manager::new(&p, false)))
                .await
                .is_ok()
        );
        let invalid = engine
            .load(&queue.root_partition(), true, |_| panic!("normal queue"))
            .await;
        assert_eq!(invalid.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
