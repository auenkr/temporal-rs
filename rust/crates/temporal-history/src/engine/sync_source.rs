//! Source-side replication artifacts. Never sanitize the cached workflow in place.
use super::*;
use temporal_chasm::transition_history::{check_staleness, compare};
use temporal_persistence::{manager::history::ReadHistoryBranchRequest, version_history};
use temporal_proto::temporal::{
    api::common::v1::DataBlob,
    server::api::{
        history::v1::VersionHistory,
        persistence::v1::{self as pb, VersionedTransition as Transition},
        replication::v1::{self as rep, versioned_transition_artifact::StateAttributes},
    },
};

impl WorkflowApi {
    pub async fn sync_workflow_state(
        &self,
        req: api::SyncWorkflowStateRequest,
    ) -> Result<api::SyncWorkflowStateResponse> {
        let key = key(req.namespace_id, req.execution)?;
        let shard = self.shard()?;
        let mut lease = if [0, workflow_archetype_id()].contains(&req.archetype_id) {
            self.located(&shard, key.clone(), None).await?
        } else {
            self.any_run(&shard, &key, req.archetype_id).await?
        };
        if lease.state().expect("loaded").has_buffered_events() {
            return Err(ServiceError::workflow_not_ready("workflow has buffered events").into());
        }
        // Read under the run lock so speculative changes never enter a source artifact.
        let record = shard
            .get_workflow_execution(lease.locked_run().clone())
            .await?
            .state;
        lease.release()?;
        let info = &record.execution_info;
        if info.transition_history.is_empty() {
            return Err(ServiceError::failed_precondition("Transition history disabled").into());
        }
        let successor = info.successor_run_id.clone();
        let branch = version_history::current(
            info.version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing version histories"))?,
        )?
        .clone();
        let target = req
            .versioned_transition
            .filter(|target| can_mutate(info, target));
        let attributes = state_attributes(describe::record_to_proto(record), target);
        let new_run_info = if successor.is_empty() {
            None
        } else {
            let next = WorkflowKey::new(key.namespace_id, key.workflow_id, successor);
            match self.successor_info(&shard, next).await {
                Ok(value) => value,
                Err(e) if signal_with_start::is_not_found(&e) => None,
                Err(e) => return Err(e),
            }
        };
        let mut event_batches = Vec::new();
        if let Some(histories) = req
            .version_histories
            .filter(|h| !h.histories.is_empty() && !branch.items.is_empty())
        {
            let (lca, _) = version_history::find_lca_item_and_index(
                histories.histories.iter().map(|h| h.items.as_slice()),
                &branch.items,
            )?;
            let last = version_history::last_item(&branch)?;
            if lca != last {
                event_batches =
                    read_batches(shard.as_ref(), &branch, lca.event_id + 1, last.event_id + 1)
                        .await?;
            }
        }
        Ok(api::SyncWorkflowStateResponse {
            versioned_transition_artifact: Some(rep::VersionedTransitionArtifact {
                state_attributes: Some(attributes),
                event_batches,
                new_run_info,
                ..Default::default()
            }),
        })
    }

    async fn successor_info(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
    ) -> Result<Option<rep::NewRunInfo>> {
        let mut lease = self.located(shard, key, None).await?;
        let state = lease.state().expect("loaded");
        let branch = version_history::current(
            state
                .execution_info()
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing version histories"))?,
        )?
        .clone();
        let run_id = state.workflow_key().run_id;
        lease.release()?;
        let batches = read_batches(shard.as_ref(), &branch, 1, 2).await?;
        Ok(batches.into_iter().next().map(|batch| rep::NewRunInfo {
            run_id,
            event_batch: Some(batch),
        }))
    }
}

async fn read_batches(
    shard: &dyn ShardContext,
    branch: &VersionHistory,
    start: i64,
    end: i64,
) -> Result<Vec<DataBlob>> {
    // Pinned SyncStateRetriever reads one raw page, leaving older gaps to backfill.
    let page = shard
        .services()
        .execution_manager
        .read_raw_history_branch(&ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: branch.branch_token.to_vec(),
            min_event_id: start,
            max_event_id: end,
            page_size: 32,
            next_page_token: Vec::new(),
        })
        .await?;
    Ok(page
        .history_event_blobs
        .into_iter()
        .map(Into::into)
        .collect())
}

pub(crate) fn can_mutate(info: &pb::WorkflowExecutionInfo, target: &Transition) -> bool {
    let Some(first) = info
        .sub_state_machine_tombstone_batches
        .first()
        .and_then(|b| b.versioned_transition.as_ref())
    else {
        return false;
    };
    check_staleness(&info.transition_history, target).is_ok()
        && info
            .last_transition_history_break_point
            .as_ref()
            .is_none_or(|point| compare(Some(point), Some(target)).is_lt())
        && (compare(Some(first), Some(target)).is_le()
            || (first.namespace_failover_version == target.namespace_failover_version
                && target.transition_count.checked_add(1) == Some(first.transition_count)))
}

pub(crate) fn state_attributes(
    mut state: pb::WorkflowMutableState,
    target: Option<Transition>,
) -> StateAttributes {
    let info = state
        .execution_info
        .as_mut()
        .expect("record has execution info");
    info.workflow_execution_timer_task_status = 0;
    info.last_first_event_txn_id = 0;
    info.close_visibility_task_id = 0;
    info.close_transfer_task_id = 0;
    info.parent_clock = None;
    info.state_machine_timers.clear();
    info.task_generation_shard_clock_timestamp = 0;
    info.persistence_metadata = Default::default();
    if let Some(stats) = info.execution_stats.as_mut() {
        stats.storage_usage = None;
    }
    for child in state.child_execution_infos.values_mut() {
        child.clock = None;
    }
    let mut nodes = Vec::new();
    visit_nodes(
        &mut info.sub_state_machines_by_type,
        &mut Vec::new(),
        target.as_ref(),
        &mut nodes,
    );
    let Some(min) = target.as_ref() else {
        return StateAttributes::SyncWorkflowStateSnapshotAttributes(
            rep::SyncWorkflowStateSnapshotAttributes { state: Some(state) },
        );
    };
    let newer = |last: Option<&Transition>| compare(last, Some(min)).is_gt();
    macro_rules! updated {
        ($map:expr) => {{
            $map.retain(|_, v| newer(v.last_update_versioned_transition.as_ref()));
            $map
        }};
    }
    let mut updates = std::mem::take(&mut info.update_infos);
    let mut tombstones = std::mem::take(&mut info.sub_state_machine_tombstone_batches);
    tombstones.retain(|b| newer(b.versioned_transition.as_ref()));
    info.sub_state_machines_by_type.clear();
    if !newer(
        info.signal_request_ids_last_update_versioned_transition
            .as_ref(),
    ) {
        state.signal_requested_ids.clear();
    }
    state.chasm_nodes.retain(|_, n| {
        newer(
            n.metadata
                .as_ref()
                .and_then(|m| m.last_update_versioned_transition.as_ref()),
        )
    });
    let mutation = pb::WorkflowMutableStateMutation {
        updated_activity_infos: updated!(state.activity_infos),
        updated_timer_infos: updated!(state.timer_infos),
        updated_child_execution_infos: updated!(state.child_execution_infos),
        updated_request_cancel_infos: updated!(state.request_cancel_infos),
        updated_signal_infos: updated!(state.signal_infos),
        updated_update_infos: updated!(updates),
        updated_chasm_nodes: state.chasm_nodes,
        updated_sub_state_machines: nodes,
        sub_state_machine_tombstone_batches: tombstones,
        signal_requested_ids: state.signal_requested_ids,
        execution_info: state.execution_info,
        execution_state: state.execution_state,
    };
    StateAttributes::SyncWorkflowStateMutationAttributes(rep::SyncWorkflowStateMutationAttributes {
        exclusive_start_versioned_transition: target,
        state_mutation: Some(mutation),
    })
}

fn visit_nodes(
    children: &mut std::collections::BTreeMap<String, pb::StateMachineMap>,
    path: &mut Vec<pb::StateMachineKey>,
    target: Option<&Transition>,
    out: &mut Vec<pb::workflow_mutable_state_mutation::StateMachineNodeMutation>,
) {
    for (kind, map) in children {
        for (id, node) in &mut map.machines_by_id {
            node.transition_count = 1;
            path.push(pb::StateMachineKey {
                r#type: kind.clone(),
                id: id.clone(),
            });
            if target.is_some()
                && compare(node.last_update_versioned_transition.as_ref(), target).is_gt()
            {
                out.push(
                    pb::workflow_mutable_state_mutation::StateMachineNodeMutation {
                        path: Some(pb::StateMachinePath { path: path.clone() }),
                        data: node.data.clone(),
                        initial_versioned_transition: node.initial_versioned_transition,
                        last_update_versioned_transition: node.last_update_versioned_transition,
                    },
                );
            }
            visit_nodes(&mut node.children, path, target, out);
            path.pop();
        }
    }
}
