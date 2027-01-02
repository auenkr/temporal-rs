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
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionStartedEventAttributes, history_event::Attributes,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNexusCompletion, chasm_nexus_completion::Outcome,
};
use temporal_proto::temporal::server::api::schedule::v1::CompletedResult;

/// What history proves about a target that another owner created.
pub(in crate::engine) struct Proof {
    /// The run created by the scheduler's own request.
    pub run_id: String,
    /// The registration stored by that run, with its execution watermark.
    pub reference: ComponentRef,
    /// The single terminal outcome, or none while the run is open.
    pub completion: Option<ChasmNexusCompletion>,
}

impl Proof {
    /// A result recorded before the run ID was known has to be this one.
    pub(in crate::engine) fn agrees(&self, recorded: Option<&CompletedResult>) -> bool {
        let Some(recorded) = recorded else {
            return true;
        };
        let Some(completion) = &self.completion else {
            return false;
        };
        let status = match &completion.outcome {
            Some(Outcome::Success(_)) => Status::Completed,
            Some(Outcome::Failure(failure)) => match &failure.failure_info {
                Some(FailureInfo::CanceledFailureInfo(_)) => Status::Canceled,
                Some(FailureInfo::TimeoutFailureInfo(_)) => Status::TimedOut,
                _ => Status::Failed,
            },
            None => return false,
        };
        recorded.status() == status
            && recorded.close_time.is_some()
            && recorded.close_time == completion.close_time
    }
}

pub(super) fn target_lookup(
    shard: &dyn ShardContext,
    namespace: &str,
    request: &StartWorkflowExecutionRequest,
) -> WorkflowKeyRequest {
    WorkflowKeyRequest {
        shard_id: workflow_shard(
            namespace,
            &request.workflow_id,
            shard.services().config.shard_count,
        ),
        namespace_id: namespace.to_owned(),
        workflow_id: request.workflow_id.clone(),
        run_id: String::new(),
        archetype_id: workflow_archetype_id(),
    }
}

fn unmatched() -> Error {
    Error::invalid_argument("unmatched scheduler target")
}

/// Resolves an ambiguous start from history alone. It never creates or changes
/// a run. Any error leaves the start pending, as a missing target does not show
/// whether the earlier call had created one.
pub(in crate::engine) async fn reconcile(
    shard: &dyn ShardContext,
    namespace: &str,
    request: &StartWorkflowExecutionRequest,
) -> Result<Proof> {
    let manager = &shard.services().execution_manager;
    let mut lookup = target_lookup(shard, namespace, request);
    let current = manager.get_current_execution(&lookup).await?.run_id;
    if current.is_empty() {
        return Err(unmatched());
    }
    lookup.run_id.clone_from(&current);
    let record = manager.get_workflow_execution(&lookup).await?;
    let running = record.state.execution_state.status() == Status::Running;
    // Retry successors have request IDs of their own. Only the first run of
    // the chain can carry the scheduler's request.
    let first = record.state.execution_info.first_execution_run_id.clone();
    if first.is_empty() {
        return Err(unmatched());
    }
    lookup.run_id.clone_from(&first);
    let mut matched = request.clone();
    let reference = registration(shard, &lookup, &mut matched, running && first == current).await?;
    let completion = if first == current && running {
        None
    } else {
        let target = WorkflowKey::new(namespace, &request.workflow_id, &first);
        let (terminal, completion) = receipt(shard, &target, &reference, &matched).await?;
        if terminal != current {
            return Err(unmatched());
        }
        Some(completion)
    };
    Ok(Proof {
        run_id: first,
        reference,
        completion,
    })
}

pub(in crate::engine) async fn adopt(
    shard: &dyn ShardContext,
    namespace: &str,
    request: &mut StartWorkflowExecutionRequest,
) -> Result<String> {
    let mut lookup = target_lookup(shard, namespace, request);
    let current = shard
        .services()
        .execution_manager
        .get_current_execution(&lookup)
        .await?;
    if current.start_request_id != request.request_id || current.run_id.is_empty() {
        return Err(unmatched());
    }
    lookup.run_id = current.run_id;
    registration(shard, &lookup, request, true).await?;
    Ok(lookup.run_id)
}

// Match the first run of a chain to the scheduler's request.
pub(super) async fn registration(
    shard: &dyn ShardContext,
    lookup: &WorkflowKeyRequest,
    request: &mut StartWorkflowExecutionRequest,
    running: bool,
) -> Result<ComponentRef> {
    let invalid = unmatched;
    let manager = &shard.services().execution_manager;
    let record = manager.get_workflow_execution(lookup).await?;
    let state = &record.state;
    let info = &state.execution_info;
    if (state.execution_state.status() == Status::Running) != running
        || state.execution_state.run_id != lookup.run_id
        || state.execution_state.create_request_id != request.request_id
        || info.first_execution_run_id != lookup.run_id
        || info.base_execution_info.is_some()
    {
        return Err(invalid());
    }
    let histories = info.version_histories.as_ref().ok_or_else(invalid)?;
    let branch = version_history::current(histories)?;
    if histories.histories.len() != 1
        || version_history::last_item(branch)?.event_id != state.next_event_id - 1
    {
        return Err(invalid());
    }
    let page = manager
        .read_history_branch(&ReadHistoryBranchRequest {
            shard_id: lookup.shard_id,
            branch_token: branch.branch_token.to_vec(),
            min_event_id: 1,
            max_event_id: 2,
            page_size: 1,
            next_page_token: Vec::new(),
        })
        .await?;
    let event = page.history_events.first().ok_or_else(invalid)?;
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) =
        event.attributes.as_ref()
    else {
        return Err(invalid());
    };
    if page.size > 8 * 1024 * 1024
        || event.event_id != 1
        || event.version != version_history::event_version(branch, 1)?
    {
        return Err(invalid());
    }
    registered_start(start, &lookup.run_id, request)
}

/// Match the first event of a run to the scheduler's request, and replace the
/// expected callback by the stored one.
pub(super) fn registered_start(
    start: &WorkflowExecutionStartedEventAttributes,
    run: &str,
    request: &mut StartWorkflowExecutionRequest,
) -> Result<ComponentRef> {
    let invalid = unmatched;
    if start.original_execution_run_id != run
        || start.first_execution_run_id != run
        || start.workflow_id != request.workflow_id
        || start.workflow_type != request.workflow_type
        || start.task_queue != request.task_queue
        || start.input != request.input
        || start.retry_policy != request.retry_policy
        || start.workflow_run_timeout != request.workflow_run_timeout
    {
        return Err(invalid());
    }
    let [callback] = start.completion_callbacks.as_slice() else {
        return Err(invalid());
    };
    let Some(temporal_proto::temporal::api::common::v1::callback::Variant::Nexus(nexus)) =
        &callback.variant
    else {
        return Err(invalid());
    };
    let token = nexus
        .header
        .get("temporal-callback-token")
        .ok_or_else(invalid)?;
    let (raw, action) =
        temporal_chasm::nexus::unpack_callback_token(token).map_err(|_| invalid())?;
    let mut root = ComponentRef::deserialize(&raw)?;
    if action != request.request_id
        || *callback != temporal_chasm::nexus::generate_callback(root.serialize(), &action, true)
    {
        return Err(invalid());
    }
    let stored = root.clone();
    root.execution_last_update = None;
    let canonical = temporal_chasm::nexus::generate_callback(root.serialize(), &action, true);
    if request.completion_callbacks.as_slice() != [canonical] {
        return Err(invalid());
    }
    request
        .completion_callbacks
        .clone_from(&start.completion_callbacks);
    Ok(stored)
}

async fn probe(
    shard: &dyn ShardContext,
    namespace: &str,
    mut altered: StartWorkflowExecutionRequest,
    reconciling: bool,
) -> Result<()> {
    if reconciling {
        reconcile(shard, namespace, &altered).await.map(drop)
    } else {
        adopt(shard, namespace, &mut altered).await.map(drop)
    }
}

// Run with every adoption. Each altered expectation must fail against the
// persisted Go target, and none may create or select another run.
pub(in crate::engine) async fn reject_unmatched(
    shard: &dyn ShardContext,
    namespace: &str,
    request: &StartWorkflowExecutionRequest,
    reconciling: bool,
) -> Result<usize> {
    let failed = |name: &str| Error::internal(format!("scheduler adoption accepted {name}"));
    let mut missing = request.clone();
    missing.workflow_id.push_str("-missing");
    if !matches!(
        probe(shard, namespace, missing, reconciling).await,
        Err(Error::Persistence(
            temporal_persistence::PersistenceError::NotFound(_)
        ))
    ) {
        return Err(failed("missing target"));
    }
    type Edit = fn(&mut StartWorkflowExecutionRequest);
    let edits: [(&str, Edit); 7] = [
        ("request", |r| r.request_id.push_str("-other")),
        ("type", |r| r.workflow_type = None),
        ("queue", |r| r.task_queue = None),
        ("input", |r| r.input = None),
        ("retry", |r| {
            r.retry_policy = match r.retry_policy.take() {
                Some(_) => None,
                None => Some(Default::default()),
            }
        }),
        ("timeout", |r| {
            r.workflow_run_timeout = Some(prost_types::Duration {
                seconds: 12_345,
                nanos: 0,
            })
        }),
        ("callback", |r| r.completion_callbacks.clear()),
    ];
    for (name, edit) in edits {
        let mut altered = request.clone();
        edit(&mut altered);
        if !matches!(probe(shard, namespace, altered, reconciling).await,
            Err(Error::Service(err)) if err.to_string().contains("unmatched scheduler target"))
        {
            return Err(failed(name));
        }
    }
    Ok(edits.len() + 1)
}

/// What the scheduler is told about a run that ends its chain. None for any
/// other event, and for a run with a successor.
pub(super) fn terminal_outcome(
    start: &WorkflowExecutionStartedEventAttributes,
    close: Attributes,
) -> Option<(Status, Outcome)> {
    // A retried run only ends the chain once its attempts are used up.
    let last_attempt = |state: RetryState| {
        start.initiator() != ContinueAsNewInitiator::Retry
            || (state == RetryState::MaximumAttemptsReached
                && start
                    .retry_policy
                    .as_ref()
                    .is_some_and(|policy| policy.maximum_attempts == start.attempt))
    };
    let failure = |message: &str, info| {
        Outcome::Failure(Failure {
            message: message.into(),
            failure_info: Some(info),
            ..Default::default()
        })
    };
    Some(match close {
        Attributes::WorkflowExecutionCompletedEventAttributes(done)
            if done.new_execution_run_id.is_empty() =>
        {
            let payload = done
                .result
                .and_then(|result| result.payloads.into_iter().next());
            (
                Status::Completed,
                Outcome::Success(payload.unwrap_or_default()),
            )
        }
        Attributes::WorkflowExecutionFailedEventAttributes(failed)
            if failed.new_execution_run_id.is_empty() && last_attempt(failed.retry_state()) =>
        {
            (Status::Failed, Outcome::Failure(failed.failure?))
        }
        Attributes::WorkflowExecutionCanceledEventAttributes(canceled) => (
            Status::Canceled,
            failure(
                "operation canceled",
                FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
                    details: canceled.details,
                    ..Default::default()
                }),
            ),
        ),
        Attributes::WorkflowExecutionTimedOutEventAttributes(timeout)
            if timeout.new_execution_run_id.is_empty() && last_attempt(timeout.retry_state()) =>
        {
            (
                Status::TimedOut,
                failure(
                    "operation exceeded internal timeout",
                    FailureInfo::TimeoutFailureInfo(Default::default()),
                ),
            )
        }
        _ => return None,
    })
}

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
        let (status, outcome) = close
            .attributes
            .and_then(|event| terminal_outcome(&start, event))
            .ok_or_else(invalid)?;
        if status != execution.status() {
            return Err(invalid());
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_early_result_has_to_match_the_proven_one() {
        let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 7 });
        let proof = |outcome| Proof {
            run_id: "run".into(),
            reference: ComponentRef::default(),
            completion: Some(ChasmNexusCompletion {
                close_time: at(1),
                outcome: Some(outcome),
                ..Default::default()
            }),
        };
        let recorded = |status: Status, close_time| CompletedResult {
            status: status as i32,
            close_time,
        };
        let failure = |failure_info| {
            Outcome::Failure(Failure {
                failure_info,
                ..Default::default()
            })
        };
        for (outcome, status) in [
            (Outcome::Success(Default::default()), Status::Completed),
            (failure(None), Status::Failed),
            (
                failure(Some(FailureInfo::TimeoutFailureInfo(Default::default()))),
                Status::TimedOut,
            ),
            (
                failure(Some(FailureInfo::CanceledFailureInfo(Default::default()))),
                Status::Canceled,
            ),
        ] {
            let proof = proof(outcome);
            assert!(proof.agrees(None));
            assert!(proof.agrees(Some(&recorded(status, at(1)))));
            assert!(!proof.agrees(Some(&recorded(status, at(2)))));
            assert!(!proof.agrees(Some(&recorded(status, None))));
            assert!(!proof.agrees(Some(&recorded(Status::Terminated, at(1)))));
        }
        let open = Proof {
            completion: None,
            ..proof(failure(None))
        };
        assert!(open.agrees(None));
        assert!(!open.agrees(Some(&recorded(Status::Completed, at(1)))));
    }
}
