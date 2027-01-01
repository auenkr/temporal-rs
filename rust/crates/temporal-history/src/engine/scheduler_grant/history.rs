use super::*;
use temporal_chasm::component_ref::ComponentRef;
use temporal_common::shard::workflow_shard;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_persistence::types::WorkflowKeyRequest;
use temporal_persistence::version_history;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNexusCompletion, chasm_nexus_completion::Outcome,
};

pub(super) async fn receipt(
    shard: &dyn ShardContext,
    target: &WorkflowKey,
    reference: &ComponentRef,
    action: &str,
) -> Result<ChasmNexusCompletion> {
    let invalid = || Error::invalid_argument("missing or stale scheduler history evidence");
    let services = shard.services();
    let manager = &services.execution_manager;
    let shard_id = workflow_shard(
        &target.namespace_id,
        &target.workflow_id,
        services.config.shard_count,
    );
    let lookup = WorkflowKeyRequest {
        shard_id,
        namespace_id: target.namespace_id.clone(),
        workflow_id: target.workflow_id.clone(),
        run_id: target.run_id.clone(),
        archetype_id: workflow_archetype_id(),
    };
    let record = manager.get_workflow_execution(&lookup).await?;
    let state = &record.state;
    let execution = &state.execution_state;
    let info = &state.execution_info;
    if execution.status() != WorkflowExecutionStatus::Completed
        || execution.run_id != target.run_id
        || execution.create_request_id != action
        || info.namespace_id != target.namespace_id
        || info.workflow_id != target.workflow_id
        || info.base_execution_info.is_some()
        || !(3..=1025).contains(&state.next_event_id)
    {
        return Err(invalid());
    }
    let histories = info.version_histories.as_ref().ok_or_else(invalid)?;
    let branch = version_history::current(histories)?;
    let tip = version_history::last_item(branch)?;
    if histories.histories.len() != 1 || tip.event_id != state.next_event_id - 1 {
        return Err(invalid());
    }
    let mut read = ReadHistoryBranchRequest {
        shard_id,
        branch_token: branch.branch_token.to_vec(),
        min_event_id: 1,
        max_event_id: state.next_event_id,
        page_size: 16,
        next_page_token: Vec::new(),
    };
    let mut remaining = 8 * 1024 * 1024usize;
    let mut pages = 0;
    let mut next = 1;
    let mut first = None;
    let mut last = None;
    loop {
        if pages >= 65 {
            return Err(invalid());
        }
        let page = manager.read_history_branch(&read).await?;
        pages += 1;
        remaining = remaining.checked_sub(page.size).ok_or_else(invalid)?;
        let empty = page.history_events.is_empty();
        for event in page.history_events {
            if event.event_id != next
                || next > tip.event_id
                || event.version != version_history::event_version(branch, next)?
            {
                return Err(invalid());
            }
            if next == 1 {
                first = event.attributes;
            } else if next == tip.event_id {
                last = Some(event);
            }
            next += 1;
        }
        if page.next_page_token.is_empty() {
            break;
        }
        if empty || page.next_page_token == read.next_page_token {
            return Err(invalid());
        }
        read.next_page_token = page.next_page_token;
    }
    if next != state.next_event_id {
        return Err(invalid());
    }
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = first else {
        return Err(invalid());
    };
    let registration =
        temporal_chasm::nexus::generate_callback(reference.serialize(), action, true);
    if start.workflow_id != target.workflow_id
        || start.original_execution_run_id != target.run_id
        || start.first_execution_run_id != target.run_id
        || start.completion_callbacks.as_slice() != [registration]
    {
        return Err(invalid());
    }
    let close = last.ok_or_else(invalid)?;
    let Some(Attributes::WorkflowExecutionCompletedEventAttributes(completed)) =
        close.attributes.as_ref()
    else {
        return Err(invalid());
    };
    if close.event_time.is_none() || close.event_time != info.close_time {
        return Err(invalid());
    }
    let payload = completed
        .result
        .as_ref()
        .and_then(|result| result.payloads.first());
    eprintln!(
        "scheduler history receipt {action} {} {shard_id} {} {pages}",
        target.run_id, close.event_id
    );
    Ok(ChasmNexusCompletion {
        request_id: action.to_owned(),
        close_time: close.event_time,
        outcome: Some(Outcome::Success(payload.cloned().unwrap_or_default())),
        ..Default::default()
    })
}
