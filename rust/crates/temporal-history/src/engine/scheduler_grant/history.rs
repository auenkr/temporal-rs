use super::*;
use temporal_chasm::component_ref::ComponentRef;
use temporal_common::shard::workflow_shard;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_persistence::types::WorkflowKeyRequest;
use temporal_persistence::version_history;
use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewInitiator, RetryState, TimeoutType, WorkflowExecutionStatus as Status,
};
use temporal_proto::temporal::api::failure::v1::{
    CanceledFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNexusCompletion, chasm_nexus_completion::Outcome,
};

pub(super) async fn receipt(
    shard: &dyn ShardContext,
    target: &WorkflowKey,
    reference: &ComponentRef,
    decision: &StartWorkflowExecutionRequest,
) -> Result<(String, ChasmNexusCompletion)> {
    let action = decision.request_id.as_str();
    let invalid = || Error::invalid_argument("missing or stale scheduler history evidence");
    let services = shard.services();
    let manager = &services.execution_manager;
    let shard_id = workflow_shard(
        &target.namespace_id,
        &target.workflow_id,
        services.config.shard_count,
    );
    let mut lookup = WorkflowKeyRequest {
        shard_id,
        namespace_id: target.namespace_id.clone(),
        workflow_id: target.workflow_id.clone(),
        run_id: target.run_id.clone(),
        archetype_id: workflow_archetype_id(),
    };
    let mut remaining = 8 * 1024 * 1024usize;
    let mut pages = 0;
    let mut total = 0;
    let mut previous = String::new();
    let mut retry = None;
    let mut seen = std::collections::HashSet::new();
    loop {
        if seen.len() >= 16 || !seen.insert(lookup.run_id.clone()) {
            return Err(invalid());
        }
        let record = manager.get_workflow_execution(&lookup).await?;
        let state = &record.state;
        let execution = &state.execution_state;
        let info = &state.execution_info;
        if !matches!(
            execution.status(),
            Status::Completed
                | Status::Failed
                | Status::Canceled
                | Status::TimedOut
                | Status::ContinuedAsNew
        ) || execution.run_id != lookup.run_id
            || (previous.is_empty() && execution.create_request_id != action)
            || info.first_execution_run_id != target.run_id
            || info.namespace_id != target.namespace_id
            || info.workflow_id != target.workflow_id
            || info.base_execution_info.is_some()
            || !(3..=1025 - total).contains(&state.next_event_id)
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
        let mut next = 1;
        let mut first = None;
        let mut last = None;
        let page_limit = if std::env::var("EVALS_RECEIPT_ONE_PAGE").as_deref() == Ok("1") {
            1
        } else {
            65
        };
        loop {
            if pages >= page_limit {
                return Err(Error::invalid_argument(
                    "scheduler history page limit reached",
                ));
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
        if previous.is_empty()
            && (start.workflow_type != decision.workflow_type
                || start.task_queue != decision.task_queue
                || start.input != decision.input
                || start.retry_policy != decision.retry_policy
                || start.workflow_run_timeout != decision.workflow_run_timeout
                || start.completion_callbacks != decision.completion_callbacks)
        {
            return Err(Error::invalid_argument("scheduler start decision mismatch"));
        }
        if start.workflow_id != target.workflow_id
            || start.original_execution_run_id != lookup.run_id
            || start.first_execution_run_id != target.run_id
            || start.completion_callbacks.as_slice() != [registration]
        {
            return Err(invalid());
        }
        if !previous.is_empty() && std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("stale-link")
        {
            previous = lookup.run_id.clone();
        }
        if start.continued_execution_run_id != previous
            || start.attempt != info.attempt
            || match retry.take() {
                Some((attempt, policy, failure)) => {
                    start.initiator() != ContinueAsNewInitiator::Retry
                        || start.attempt != attempt
                        || start.retry_policy != policy
                        || start.continued_failure != failure
                }
                None => {
                    start.initiator() == ContinueAsNewInitiator::Retry
                        || (!previous.is_empty() && start.attempt != 1)
                }
            }
        {
            return Err(Error::invalid_argument("inconsistent scheduler run link"));
        }
        total += tip.event_id;
        let close = last.ok_or_else(invalid)?;
        if close.event_time.is_none() || close.event_time != info.close_time {
            return Err(invalid());
        }
        let retry_link = |failure: Failure| {
            let policy = start.retry_policy.as_ref().ok_or_else(invalid)?;
            if start.attempt < 1
                || (policy.maximum_attempts > 0 && start.attempt >= policy.maximum_attempts)
            {
                return Err(invalid());
            }
            Ok((
                start.attempt.checked_add(1).ok_or_else(invalid)?,
                start.retry_policy.clone(),
                Some(failure),
            ))
        };
        let successor = match (execution.status(), close.attributes.as_ref()) {
            (
                Status::ContinuedAsNew,
                Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(link)),
            ) => Some(&link.new_execution_run_id),
            (Status::Failed, Some(Attributes::WorkflowExecutionFailedEventAttributes(link)))
                if link.retry_state() == RetryState::InProgress =>
            {
                retry = Some(retry_link(link.failure.clone().ok_or_else(invalid)?)?);
                Some(&link.new_execution_run_id)
            }
            (
                Status::TimedOut,
                Some(Attributes::WorkflowExecutionTimedOutEventAttributes(link)),
            ) if link.retry_state() == RetryState::InProgress => {
                retry = Some(retry_link(temporal_common::failure::timeout(
                    "workflow timeout",
                    TimeoutType::StartToClose,
                ))?);
                Some(&link.new_execution_run_id)
            }
            _ => None,
        };
        if let Some(mut successor) = successor.cloned() {
            if std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("missing-link") {
                successor.clear();
            }
            if successor.is_empty() || successor != info.new_execution_run_id {
                return Err(Error::invalid_argument("missing scheduler run link"));
            }
            previous = std::mem::replace(&mut lookup.run_id, successor);
            continue;
        }
        if !info.new_execution_run_id.is_empty() {
            return Err(invalid());
        }
        let outcome = match (execution.status(), close.attributes.ok_or_else(invalid)?) {
            (Status::Completed, Attributes::WorkflowExecutionCompletedEventAttributes(done))
                if done.new_execution_run_id.is_empty() =>
            {
                let payload = done
                    .result
                    .and_then(|result| result.payloads.into_iter().next());
                Outcome::Success(payload.unwrap_or_default())
            }
            (Status::Failed, Attributes::WorkflowExecutionFailedEventAttributes(failed))
                if failed.new_execution_run_id.is_empty()
                    && (start.initiator() != ContinueAsNewInitiator::Retry
                        || (failed.retry_state() == RetryState::MaximumAttemptsReached
                            && start.retry_policy.as_ref().is_some_and(|policy| {
                                policy.maximum_attempts == start.attempt
                            }))) =>
            {
                Outcome::Failure(failed.failure.ok_or_else(invalid)?)
            }
            (Status::Canceled, Attributes::WorkflowExecutionCanceledEventAttributes(canceled)) => {
                Outcome::Failure(Failure {
                    message: "operation canceled".into(),
                    failure_info: Some(FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
                        details: canceled.details,
                        ..Default::default()
                    })),
                    ..Default::default()
                })
            }
            (Status::TimedOut, Attributes::WorkflowExecutionTimedOutEventAttributes(timeout))
                if timeout.new_execution_run_id.is_empty()
                    && (start.initiator() != ContinueAsNewInitiator::Retry
                        || (timeout.retry_state() == RetryState::MaximumAttemptsReached
                            && start.retry_policy.as_ref().is_some_and(|policy| {
                                policy.maximum_attempts == start.attempt
                            }))) =>
            {
                Outcome::Failure(Failure {
                    message: "operation exceeded internal timeout".into(),
                    failure_info: Some(FailureInfo::TimeoutFailureInfo(Default::default())),
                    ..Default::default()
                })
            }
            _ => return Err(invalid()),
        };
        eprintln!(
            "scheduler history receipt {action} {} {shard_id} {total} {pages}",
            target.run_id
        );
        return Ok((
            lookup.run_id,
            ChasmNexusCompletion {
                request_id: action.to_owned(),
                close_time: close.event_time,
                outcome: Some(outcome),
                ..Default::default()
            },
        ));
    }
}
