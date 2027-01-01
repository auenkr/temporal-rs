//! Workflow operations of the shard's history engine. The queue engine owns
//! this object, so keep only a weak reference back to the shard.
mod activity;
mod activity_control;
mod activity_failure;
mod activity_options;
pub(crate) mod background;
pub mod callback;
pub mod child;
mod command_attributes;
mod commands;
pub(crate) mod concurrency;
mod continuation;
mod delete;
pub(crate) mod describe;
mod eager;
pub mod external;
mod history;
mod history_reverse;
pub mod machines;
mod namespace_mutation;
pub mod nexus_cancel;
mod nexus_completion;
mod nexus_start;
mod pause;
mod query;
pub(crate) mod query_deadline;
mod replication;
pub(crate) use replication::{closing_task, flushed_signals, retained_update};
mod reset;
pub mod reset_versions;
pub(crate) mod scheduler;
#[cfg(feature = "eval-scheduler-chain")]
pub(crate) mod scheduler_grant;
mod session;
mod signal;
mod signal_with_start;
mod standalone;
mod standby;
mod start;
pub(crate) mod sync_source;
mod tasks;
mod time_skipping;
mod timers;
mod updates;
mod verify;
mod worker_group;
mod workflow_options;
mod workflow_task_completion;

pub use updates::Matching;

use std::sync::{Arc, Weak};

use temporal_common::error::ServiceError;
use temporal_common::locks::Priority;
use temporal_persistence::types::{UpdateWorkflowMode, workflow_archetype_id};
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::historyservice::v1 as api;

use crate::constants::EMPTY_EVENT_ID;
use crate::error::{Error, Result};
use crate::shard::ShardContext;
use crate::tasks::WorkflowKey;
use crate::workflow::cache::{Cache, Lease, Write, WriteEffects};
use crate::workflow::mutable_state::{
    MutableState, Settings, StickyClearReason, TransactionPolicy,
};

pub struct WorkflowApi {
    namespace_metadata: Option<temporal_persistence::manager::MetadataManager>,
    history_provider: Option<temporal_persistence::archival::HistoryProvider>,
    visibility_provider: Option<temporal_persistence::archival::VisibilityProvider>,
    search: Option<Arc<HistorySearchAttributes>>,
    replication_clients: Option<Arc<dyn temporal_client::Bean>>,
    reset_versions: Option<Arc<reset_versions::ResetVersions>>,
    pub(crate) limiter_waiters: crate::handler::concurrency::Registry,
    shard: Weak<dyn ShardContext>,
    cache: Cache,
    dynamic: Arc<temporal_dynamicconfig::Collection>,
    settings: Box<dyn Fn(&str) -> Settings + Send + Sync>,
}

pub struct HistorySearchAttributes {
    translator: temporal_validation::search_attributes::Translator,
    validator: temporal_searchattribute::Validator,
}

impl HistorySearchAttributes {
    pub fn new(
        config: &Arc<temporal_dynamicconfig::Collection>,
        translator: temporal_validation::search_attributes::Translator,
        metrics: temporal_common::metrics::Handler,
    ) -> Self {
        use temporal_dynamicconfig::keys;
        let limits = temporal_searchattribute::ValidatorConfig {
            number_of_keys_limit: keys::SEARCH_ATTRIBUTES_NUMBER_OF_KEYS_LIMIT.get(config),
            size_of_value_limit: keys::SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT.get(config),
            total_size_limit: keys::SEARCH_ATTRIBUTES_TOTAL_SIZE_LIMIT.get(config),
            allow_list: keys::VISIBILITY_ALLOW_LIST.get(config),
            suppress_error_set_system: keys::SUPPRESS_ERROR_SET_SYSTEM_SEARCH_ATTRIBUTE.get(config),
        };
        let validator = temporal_searchattribute::Validator::new(
            translator.provider.clone(),
            translator.mappers.clone(),
            translator.visibility.clone(),
            limits,
            metrics,
        );
        Self {
            translator,
            validator,
        }
    }
}

fn key(namespace: String, execution: Option<WorkflowExecution>) -> Result<WorkflowKey> {
    let execution =
        execution.ok_or_else(|| Error::invalid_argument("Missing workflow execution."))?;
    Ok(WorkflowKey::new(
        namespace,
        execution.workflow_id,
        execution.run_id,
    ))
}

pub(crate) fn validate_namespace(id: &str) -> Result<()> {
    if id.is_empty() {
        return Err(Error::invalid_argument("Missing namespace UUID."));
    }
    uuid::Uuid::parse_str(id).map_err(|_| Error::invalid_argument("Invalid namespace UUID."))?;
    Ok(())
}

fn ahead(request: VectorClock, current: VectorClock) -> bool {
    request.cluster_id == current.cluster_id
        && request.shard_id == current.shard_id
        && request.clock > current.clock
}

impl WorkflowApi {
    pub fn new(
        shard: &Arc<dyn ShardContext>,
        cache: Cache,
        dynamic: Arc<temporal_dynamicconfig::Collection>,
        settings: impl Fn(&str) -> Settings + Send + Sync + 'static,
    ) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            history_provider: None,
            visibility_provider: None,
            search: None,
            replication_clients: None,
            namespace_metadata: None,
            reset_versions: None,
            limiter_waiters: Default::default(),
            cache,
            dynamic,
            settings: Box::new(settings),
        }
    }

    pub fn with_search_attributes(mut self, search: Arc<HistorySearchAttributes>) -> Self {
        self.search = Some(search);
        self
    }

    async fn translate_events(
        &self,
        events: &mut [temporal_proto::temporal::api::history::v1::HistoryEvent],
        namespace: &str,
    ) -> Result<()> {
        if let Some(search) = &self.search {
            search.translator.outgoing_events(events, namespace).await?;
        }
        Ok(())
    }

    fn shard(&self) -> Result<Arc<dyn ShardContext>> {
        self.shard
            .upgrade()
            .filter(|shard| shard.is_valid())
            .ok_or_else(|| Error::unavailable("shard is closed"))
    }

    /// GetWorkflowLease. A newer comparable clock might mean this host lost
    /// the shard. Ask storage before reporting an invalid task token. The run
    /// may be closed.
    async fn located(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
        clock: Option<VectorClock>,
    ) -> Result<Lease> {
        if clock.is_some_and(|clock| ahead(clock, shard.current_vector_clock())) {
            shard.assert_ownership().await?;
            return Err(Error::invalid_argument("invalid task token"));
        }
        let archetype = workflow_archetype_id();
        let lease = self
            .cache
            .acquire_run(shard.as_ref(), key.clone(), archetype, Priority::High)
            .await?;
        let mut lease = lease
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() && key.run_id.is_empty() {
            let run = state.workflow_key().run_id;
            let current = self
                .cache
                .current_run_id(shard.as_ref(), key, archetype, Priority::High)
                .await?;
            if run != current {
                lease.release()?;
                return Err(Error::unavailable(
                    "unable to locate current workflow execution",
                ));
            }
        }
        Ok(lease)
    }

    async fn running(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
        clock: Option<VectorClock>,
    ) -> Result<Lease> {
        let mut lease = self.located(shard, key, clock).await?;
        if lease.state().expect("loaded").is_running() {
            return Ok(lease);
        }
        Err(Error::not_found("workflow execution already completed"))
    }

    pub async fn is_workflow_task_valid(
        &self,
        req: api::IsWorkflowTaskValidRequest,
    ) -> Result<api::IsWorkflowTaskValidResponse> {
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, key(req.namespace_id, req.execution)?, req.clock)
            .await?;
        let is_valid = workflow_valid(
            lease.state().expect("loaded"),
            req.scheduled_event_id,
            req.stamp,
        );
        lease.release()?;
        Ok(api::IsWorkflowTaskValidResponse { is_valid })
    }

    pub async fn is_activity_task_valid(
        &self,
        req: api::IsActivityTaskValidRequest,
    ) -> Result<api::IsActivityTaskValidResponse> {
        if !req.component_ref.is_empty() {
            let is_valid = self
                .standalone_validity(&req.component_ref, req.stamp)
                .await?;
            return Ok(api::IsActivityTaskValidResponse { is_valid });
        }
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, key(req.namespace_id, req.execution)?, req.clock)
            .await?;
        let is_valid = activity_valid(
            lease.state().expect("loaded"),
            req.scheduled_event_id,
            req.stamp,
        );
        lease.release()?;
        Ok(api::IsActivityTaskValidResponse { is_valid })
    }

    pub async fn reset_sticky_task_queue(
        &self,
        req: api::ResetStickyTaskQueueRequest,
    ) -> Result<api::ResetStickyTaskQueueResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, key(req.namespace_id, req.execution)?, None)
            .await?;
        let state = lease.state().expect("loaded");
        if !state.session_worker_queue().is_empty() {
            return Err(ServiceError::failed_precondition(
                "workflow is bound to a session worker; its sticky task queue cannot be reset",
            )
            .into());
        }
        // Go returns Noop here. The change lives in the cache.
        state.clear_sticky_task_queue(StickyClearReason::ResetStickyTaskQueue);
        lease.release()?;
        Ok(api::ResetStickyTaskQueueResponse {})
    }

    pub async fn remove_signal_mutable_state(
        &self,
        req: api::RemoveSignalMutableStateRequest,
    ) -> Result<api::RemoveSignalMutableStateResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let namespace = shard.services().namespaces.by_id(&req.namespace_id).await?;
        let current = shard.current_cluster_name();
        if namespace.active_cluster_name() != current {
            return Err(ServiceError::namespace_not_active(
                namespace.name(),
                &current,
                namespace.active_cluster_name(),
            )
            .into());
        }
        let mut lease = self
            .running(&shard, key(req.namespace_id, req.workflow_execution)?, None)
            .await?;
        lease
            .state()
            .expect("loaded")
            .delete_signal_requested(&req.request_id);
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(api::RemoveSignalMutableStateResponse {})
    }
}

pub(crate) fn workflow_valid(state: &MutableState, id: i64, stamp: i32) -> bool {
    state
        .workflow_task_by_id(id)
        .is_some_and(|task| task.stamp == stamp && task.started_event_id == EMPTY_EVENT_ID)
}

pub(crate) fn activity_valid(state: &MutableState, id: i64, stamp: i32) -> bool {
    state
        .pending()
        .activity(id)
        .is_some_and(|task| task.stamp == stamp && task.started_event_id == EMPTY_EVENT_ID)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_compare_clocks_on_the_same_shard_and_cluster() {
        let current = VectorClock {
            shard_id: 3,
            cluster_id: 7,
            clock: 10,
        };
        assert!(!ahead(current, current));
        let next = VectorClock {
            clock: 11,
            ..current
        };
        assert!(ahead(next, current));
        assert!(!ahead(
            VectorClock {
                shard_id: 4,
                ..next
            },
            current
        ));
        assert!(!ahead(
            VectorClock {
                cluster_id: 8,
                ..next
            },
            current
        ));
    }
}
