//! Go writes and reads the database. Rust performs a metadata-only mutable
//! state transaction, which allocates one ID for the last running clock.
use std::sync::Arc;

use bytes::Bytes;
use temporal_history::error::{Error, Result};
use temporal_history::tasks::{Task, WorkflowKey};
use temporal_history::time::{Duration, Time};
use temporal_history::workflow::mutable_state::{
    MutableState, Namespace, Settings, Shard, TransactionPolicy,
};
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::execution::{ExecutionManager, UpdateWorkflowExecutionRequest};
use temporal_persistence::types::{UpdateWorkflowMode, WorkflowKeyRequest};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::persistence::v1::{NamespaceDetail, NamespaceInfo};

struct LocalShard(i32, i64);

impl Shard for LocalShard {
    fn now(&self) -> Time {
        chrono::Utc::now()
    }

    fn generate_task_ids(&self, count: usize) -> Result<Vec<i64>> {
        match count {
            0 => Ok(Vec::new()),
            1 => Ok(vec![self.1]),
            _ => Err(Error::internal("unexpected history batch")),
        }
    }

    fn new_vector_clock(&self) -> Result<VectorClock> {
        Ok(self.current_vector_clock())
    }

    fn current_vector_clock(&self) -> VectorClock {
        VectorClock {
            shard_id: self.0,
            clock: self.1,
            cluster_id: 1,
        }
    }

    fn add_speculative_workflow_task_timeout_task(&self, _: Task) -> Result<()> {
        Err(Error::internal("unexpected speculative timeout"))
    }

    fn cache_event(&self, _: &WorkflowKey, _: &HistoryEvent) {
        panic!("unexpected event")
    }

    fn current_cluster_name(&self) -> String {
        "local".into()
    }

    fn cluster_name_for_failover_version(&self, _: bool, _: i64) -> String {
        self.current_cluster_name()
    }

    fn is_version_from_same_cluster(&self, _: i64, _: i64) -> bool {
        true
    }

    fn new_history_branch(
        &self,
        _: &WorkflowKey,
        _: Duration,
        _: Duration,
        _: Duration,
    ) -> Result<Bytes> {
        Err(Error::internal("unexpected history branch"))
    }

    fn random(&self) -> f64 {
        0.5
    }
}

pub async fn modify(
    manager: &ExecutionManager,
    key: WorkflowKeyRequest,
    range_id: i64,
) -> temporal_persistence::Result<()> {
    let response = manager.get_workflow_execution(&key).await?;
    let namespace = Arc::new(Namespace::new(
        NamespaceDetail {
            info: Some(NamespaceInfo {
                id: key.namespace_id.clone(),
                name: "local".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
        false,
        0,
    ));
    let clock = range_id << temporal_history::shard::RANGE_SIZE_BITS;
    let change = || -> Result<_> {
        let mut state = MutableState::from_record(
            Arc::new(LocalShard(key.shard_id, clock)),
            Settings::default(),
            namespace.clone(),
            response.state,
            response.db_record_version,
        )?;
        assert!(!state.start_transaction(namespace, Settings::default())?);
        state.set_sticky_task_queue("rust-sticky", None)?;
        state.add_signal_requested("rust-request");
        state.close_transaction_as_mutation(TransactionPolicy::Active, None)
    };
    let (mutation, events) =
        change().map_err(|err| PersistenceError::Serialization(err.to_string()))?;
    assert!(events.is_empty() && mutation.tasks.values().all(Vec::is_empty));
    let mut request = UpdateWorkflowExecutionRequest {
        shard_id: key.shard_id,
        range_id,
        archetype_id: key.archetype_id,
        mode: UpdateWorkflowMode::UpdateCurrent,
        check_run_already_exists: false,
        update_workflow_mutation: mutation,
        update_workflow_events: events,
        new_workflow_snapshot: None,
        new_workflow_events: Vec::new(),
    };
    manager.update_workflow_execution(&mut request).await?;
    Ok(())
}
