//! Administrative repair uses the locked run's persisted branch, never a reset fork.
use super::*;
use crate::shard::AddTasksRequest;
use crate::tasks::{Category, HistoryReplication, SyncVersionedTransition};
use temporal_persistence::{manager::execution::SetWorkflowExecutionRequest, version_history};
use temporal_proto::temporal::server::api::{
    enums::v1::{TaskPriority, WorkflowExecutionState},
    history::v1::VersionHistory,
    persistence::v1::chasm_node_metadata::Attributes as Node,
};

impl WorkflowApi {
    pub async fn rebuild_mutable_state(
        &self,
        req: api::RebuildMutableStateRequest,
    ) -> Result<api::RebuildMutableStateResponse> {
        let shard = self.shard()?;
        let key = key(req.namespace_id, req.execution)?;
        let archetype_id = workflow_archetype_id();
        let mut lease = self
            .cache
            .acquire_run(shard.as_ref(), key, archetype_id, Priority::High)
            .await?;
        lease.clear();
        let locked = lease.locked_run();
        let response = shard.get_workflow_execution(locked.clone()).await?;
        let record = response.state;
        if !record.chasm_nodes.is_empty()
            && !matches!(record.chasm_nodes.get("").and_then(|r|r.metadata.attributes.as_ref()),Some(Node::ComponentAttributes(a)) if a.type_id==archetype_id)
        {
            return Err(Error::invalid_argument(
                "Rebuild only supports workflow executions, not other archetype types",
            ));
        }
        if record.chasm_nodes.len() > 1 || !record.buffered_events.is_empty() {
            return Err(Error::NotPorted(
                "rebuild with CHASM children or buffered events",
            ));
        }
        let old = &record.execution_info;
        let missing = || Error::invalid_argument("version histories is nil, cannot be rebuilt");
        let branch = version_history::current(old.version_histories.as_ref().ok_or_else(missing)?)?;
        if branch.items.is_empty() {
            return Err(missing());
        }
        let state = &record.execution_state;
        let start = state.start_time.or(old.start_time).map_or_else(
            || shard.services().time_source.now(),
            |t| crate::time::from_proto_timestamp(Some(&t)),
        );
        let request_id = state
            .request_ids
            .iter()
            .find(|(_, r)| r.event_type() == EventType::WorkflowExecutionStarted)
            .map_or(&state.create_request_id, |(id, _)| id);
        let ns = shard
            .services()
            .namespaces
            .by_id(&locked.namespace_id)
            .await?;
        let settings = (self.settings)(&locked.namespace_id);
        let count = settings.external_payloads_enabled;
        let mut run = MutableState::new(
            shard.clone(),
            settings,
            ns,
            &locked.workflow_id,
            &locked.run_id,
            start,
        );
        // Applying a close event resolves retention before the first snapshot.
        run.administrative_rebuild = true;
        run.provide_own_namespace()?;
        let (size, payloads, txn) = read_replay(
            shard.as_ref(),
            &mut run,
            &branch.branch_token,
            i64::MAX,
            request_id,
            count,
        )
        .await?;
        let events = loader(shard.as_ref());
        run.finish_rebuild(old, branch.branch_token.clone(), txn, &events)
            .await?;
        run.add_history_size(size);
        run.add_external_payloads(&payloads);
        run.set_update_condition(run.next_event_id(), response.db_record_version);
        run.restart_timeouts(&events).await?;
        let (snapshot, appended) =
            run.close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
        if !appended.is_empty() {
            return Err(Error::internal(
                "workflowRebuilder encountered new events when rebuilding mutable state",
            ));
        }
        shard
            .set_workflow_execution(SetWorkflowExecutionRequest {
                shard_id: shard.shard_id(),
                range_id: 0,
                archetype_id,
                set_workflow_snapshot: snapshot,
            })
            .await?;
        lease.release()?;
        Ok(api::RebuildMutableStateResponse {})
    }

    pub async fn generate_last_history_replication_tasks(
        &self,
        req: api::GenerateLastHistoryReplicationTasksRequest,
    ) -> Result<api::GenerateLastHistoryReplicationTasksResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let archetype_id = workflow_archetype_id();
        if ![0, archetype_id].contains(&req.archetype_id) {
            return Err(Error::NotPorted(
                "migration tasks for standalone components",
            ));
        }
        let key = key(req.namespace_id, req.execution)?;
        let mut lease = self.located(&shard, key.clone(), None).await?;
        let state = lease.state().expect("loaded");
        let (tasks, state_transition_count) = migration_tasks(state, req.target_clusters)?;
        let history_length = (state.next_event_id() - 1).max(0);
        shard
            .add_tasks(AddTasksRequest {
                namespace_id: key.namespace_id,
                workflow_id: key.workflow_id,
                archetype_id,
                tasks: [(Category::REPLICATION, tasks)].into(),
            })
            .await?;
        lease.release()?;
        Ok(api::GenerateLastHistoryReplicationTasksResponse {
            state_transition_count,
            history_length,
        })
    }
}

fn migration_tasks(state: &MutableState, targets: Vec<String>) -> Result<(Vec<Task>, i64)> {
    let info = state.execution_info();
    let history = version_history::current(
        info.version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("missing version histories"))?,
    )?;
    let last = version_history::last_item(history)?;
    let priority = TaskPriority::Low;
    let task = |kind| Task {
        workflow_key: state.workflow_key(),
        visibility_time: crate::time::ZERO,
        task_id: 0,
        kind,
    };
    let closed = state.execution_state().state() == WorkflowExecutionState::Completed;
    let mut equivalents = vec![];
    if closed {
        equivalents.push(task(TaskKind::SyncWorkflowState {
            version: last.version,
            priority,
            target_clusters: targets.clone(),
            is_force_replication: true,
        }));
    } else {
        equivalents.push(task(TaskKind::HistoryReplication(HistoryReplication {
            first_event_id: info.last_first_event_id,
            next_event_id: last.event_id + 1,
            version: last.version,
            priority,
            target_clusters: targets.clone(),
            new_run_id: String::new(),
            branch_token: Default::default(),
            new_run_branch_token: Default::default(),
        })));
        for activity in state.pending().activities().items().values() {
            let mut sync = task(TaskKind::SyncActivity {
                version: activity.version,
                scheduled_event_id: activity.scheduled_event_id,
                priority,
                target_clusters: targets.clone(),
            });
            sync.visibility_time = state.now();
            equivalents.push(sync);
        }
        equivalents.push(task(TaskKind::SyncHsm {
            priority,
            target_clusters: targets.clone(),
        }));
    }
    if let Some(transition) = state.current_versioned_transition() {
        let sync = SyncVersionedTransition {
            archetype_id: workflow_archetype_id(),
            priority,
            target_clusters: targets,
            versioned_transition: Some(*transition),
            first_event_id: info.last_first_event_id,
            first_event_version: last.version,
            next_event_id: last.event_id + 1,
            current_version_history: Some(VersionHistory {
                items: history.items.clone(),
                ..Default::default()
            }),
            last_version_history_item: None,
            new_run_id: String::new(),
            is_first_task: false,
            is_force_replication: true,
            task_equivalents: equivalents,
        };
        return Ok((
            vec![task(TaskKind::SyncVersionedTransition(Box::new(sync)))],
            1,
        ));
    }
    Ok((
        equivalents,
        if closed {
            1
        } else {
            info.state_transition_count
        },
    ))
}
