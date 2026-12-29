//! Backfill an earlier owner's inputs while the shared workflow task is still pending.
use super::*;
use temporal_persistence::manager::execution::{UpdateWorkflowExecutionRequest, WorkflowEvents};
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionSignaledEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowTaskCompletedEventAttributes, WorkflowTaskScheduledEventAttributes,
    WorkflowTaskStartedEventAttributes,
};

pub(super) async fn retain(
    api: &WorkflowApi,
    mut lease: Lease,
    remote: VersionHistory,
    batches: Vec<Vec<Stored<HistoryEvent>>>,
) -> Result<()> {
    let shard = api.shard()?;
    let loader = super::super::updates::loader(shard.as_ref());
    let (state, registry) = api.update_registry(&mut lease, shard.as_ref(), &loader);
    let key = state.workflow_key();
    let info = state.execution_info();
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::internal("missing fork histories"))?;
    let local = version_history::current(histories)?;
    let first = &batches[0][0];
    let last = batches.last().unwrap().last().unwrap();
    if !state.is_running()
        || state.is_paused()
        || !info.new_execution_run_id.is_empty()
        || histories.histories.len() > 2
        || remote.items.len() != 1
        || local.items.len() != 2
        || local.items[1].version != state.namespace().failover_version()
        || local.items[1].event_id != state.next_event_id() - 1
        || local.items[0].version != first.version
        || local.items[0].event_id != info.workflow_task_scheduled_event_id
        || first.event_id <= local.items[0].event_id
        || batches.iter().flatten().any(|event| event.task_id <= 0)
    {
        return Err(Error::NotPorted("unsupported former input branch"));
    }
    let shared = local.items[0];
    let initial = first.event_id == shared.event_id + 1;
    let mut branch = match histories
        .histories
        .iter()
        .find(|h| h.branch_token != local.branch_token)
    {
        Some(old) => {
            if old.items.len() != 1 || old.items[0].version != first.version {
                return Err(Error::NotPorted("unrelated former input branch"));
            }
            if old.items[0].event_id >= last.event_id {
                return backfill::verify_stored_batches(shard.as_ref(), old, &batches).await;
            }
            if old.items[0].event_id != first.event_id - 1 || initial {
                return Err(Error::unavailable("missing former input predecessor"));
            }
            old.clone()
        }
        None if initial => version_history::new_history(local.branch_token.clone(), vec![shared]),
        None => return Err(Error::unavailable("missing former input fork")),
    };
    if !registry.is_empty() {
        return Err(Error::NotPorted(
            "live updates during former input backfill",
        ));
    }
    let services = shard.services();
    let manager = &services.execution_manager;
    let mut read = ReadHistoryBranchRequest {
        shard_id: shard.shard_id(),
        branch_token: branch.branch_token.to_vec(),
        min_event_id: 1,
        max_event_id: first.event_id,
        page_size: 100,
        next_page_token: Vec::new(),
    };
    let mut tail = None;
    let mut previous = None;
    loop {
        let page = manager.read_history_branch_by_batch(&read).await?;
        if let Some(batch) = page.history.last() {
            tail = batch.events.last().cloned();
            previous = page.transaction_ids.last().copied();
        }
        read.next_page_token = page.next_page_token;
        if read.next_page_token.is_empty() {
            break;
        }
    }
    let mut previous = previous.ok_or_else(|| Error::unavailable("missing fork transaction"))?;
    let tail = tail.ok_or_else(|| Error::unavailable("missing fork event"))?;
    if tail.event_id != first.event_id - 1 || tail.version != first.version {
        return Err(Error::unavailable("former input predecessor mismatch"));
    }
    if initial {
        WorkflowTaskScheduledEventAttributes::of(&tail)?;
    }
    let mut prior = tail.event_type();
    for batch in &batches {
        let event = &batch[0];
        match (prior, event.event_type(), batch.len()) {
            (
                EventType::WorkflowTaskScheduled | EventType::WorkflowExecutionSignaled,
                EventType::WorkflowExecutionSignaled,
                1,
            ) => {
                let signal = WorkflowExecutionSignaledEventAttributes::of(event)?;
                if signal.signal_name.is_empty() || signal.request_id.is_empty() {
                    return Err(Error::invalid_argument("unidentified former signal"));
                }
            }
            (EventType::WorkflowExecutionSignaled, EventType::WorkflowTaskStarted, 1) => {
                if WorkflowTaskStartedEventAttributes::of(event)?.scheduled_event_id
                    != shared.event_id
                {
                    return Err(Error::invalid_argument("former task schedule mismatch"));
                }
            }
            (EventType::WorkflowTaskStarted, EventType::WorkflowTaskCompleted, 2)
                if batch[1].event_type() == EventType::WorkflowExecutionUpdateAccepted =>
            {
                let done = WorkflowTaskCompletedEventAttributes::of(event)?;
                let accepted = WorkflowExecutionUpdateAcceptedEventAttributes::of(&batch[1])?;
                let id = &accepted.protocol_instance_id;
                if done.scheduled_event_id != shared.event_id
                    || done.started_event_id != event.event_id - 1
                    || id.is_empty()
                    || accepted.accepted_request.as_ref().is_none_or(|r| {
                        r.meta.as_ref().is_none_or(|m| m.update_id != *id) || r.input.is_none()
                    })
                {
                    return Err(Error::invalid_argument("invalid former update acceptance"));
                }
            }
            _ => return Err(Error::NotPorted("unsupported former input batch")),
        }
        prior = batch.last().unwrap().event_type();
    }
    if initial {
        branch.branch_token = manager
            .fork_history_branch(&ForkHistoryBranchRequest {
                shard_id: shard.shard_id(),
                fork_branch_token: local.branch_token.to_vec(),
                fork_node_id: first.event_id,
                info: build_garbage_cleanup_info(&key.namespace_id, &key.workflow_id, &key.run_id),
            })
            .await?
            .into();
    }
    for event in batches.iter().flatten() {
        if event.event_type() == EventType::WorkflowExecutionUpdateAccepted {
            let id =
                &WorkflowExecutionUpdateAcceptedEventAttributes::of(event)?.protocol_instance_id;
            if state.execution_info().update_infos.contains_key(id) {
                continue;
            }
        } else if event.event_type() != EventType::WorkflowExecutionSignaled {
            continue;
        }
        state.reapply_event(event, &Default::default())?;
    }
    version_history::add_or_update_item(
        &mut branch,
        &version_history::item(last.event_id, last.version),
    )?;
    // Commit both histories together. The retained branch is the durable replay proof.
    let (mut mutation, mut events) =
        state.close_transaction_as_mutation(TransactionPolicy::Active, None)?;
    let histories = mutation
        .execution_info
        .version_histories
        .as_mut()
        .ok_or_else(|| Error::internal("missing winner history"))?;
    if initial {
        version_history::add(histories, branch.clone())?;
    } else {
        let existing = histories
            .histories
            .iter_mut()
            .find(|h| h.branch_token == branch.branch_token)
            .ok_or_else(|| Error::internal("missing former input history"))?;
        existing.items = branch.items;
    }
    for batch in batches {
        let transaction_id = shard
            .generate_task_ids(1)?
            .into_iter()
            .next()
            .ok_or_else(|| Error::internal("missing fork transaction ID"))?;
        events.push(WorkflowEvents {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            branch_token: branch.branch_token.to_vec(),
            prev_transaction_id: previous,
            transaction_id,
            events: batch,
        });
        previous = transaction_id;
    }
    shard
        .update_workflow_execution(UpdateWorkflowExecutionRequest {
            shard_id: shard.shard_id(),
            range_id: 0,
            archetype_id: workflow_archetype_id(),
            mode: UpdateWorkflowMode::UpdateCurrent,
            check_run_already_exists: false,
            update_workflow_mutation: mutation,
            update_workflow_events: events,
            new_workflow_snapshot: None,
            new_workflow_events: Vec::new(),
        })
        .await?;
    lease.notify();
    // Drop the lease to reload the durable non-current branch on the next delivery.
    Ok(())
}
