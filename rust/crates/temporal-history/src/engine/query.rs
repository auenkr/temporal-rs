//! Strong queries wait behind outstanding workflow tasks. Direct queries must
//! release the workflow lease before Matching calls back into History.
use super::*;
use crate::workflow::query::{QueryCompletion, QueryRegistry};
use temporal_common::error::ErrorKind;
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::{
    common::v1::{Link, link},
    enums::v1::{
        QueryRejectCondition, QueryResultType, ResourceExhaustedCause, ResourceExhaustedScope,
        TaskQueueKind, WorkflowExecutionStatus,
    },
    query::v1::{QueryRejected, WorkflowQueryResult},
    taskqueue::v1::TaskQueue,
    workflowservice::v1 as workflow,
};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    self as matching, matching_service_server::MatchingService,
};
use temporal_worker_versioning::capabilities::{WorkflowTaskVersioning, workflow_task_directive};
use tonic::{Code, Request};

// Called only after persistence succeeds, while the workflow lease is held.
pub(super) fn complete(
    registry: &QueryRegistry,
    results: impl IntoIterator<Item = (String, WorkflowQueryResult)>,
    pending: bool,
    max_answer_size: i64,
) {
    for (id, result) in results {
        let answer = result.answer.as_ref();
        if temporal_validation::size::optional_payloads(answer) as i64 > max_answer_size {
            let error = Error::invalid_argument("Blob data size exceeds limit.");
            let _ = registry.complete(&id, QueryCompletion::Failed(error));
            continue;
        }
        if let Err(error) = registry.complete(&id, QueryCompletion::Succeeded(Box::new(result))) {
            // A cancelled caller has already unregistered. Invalid answers
            // must wake a still-present caller, without failing the write.
            let _ = registry.complete(&id, QueryCompletion::Failed(error));
        }
    }
    if !pending {
        for id in registry.buffered_ids() {
            let _ = registry.complete(&id, QueryCompletion::Unblocked);
        }
    }
}

fn rejected(status: WorkflowExecutionStatus, condition: QueryRejectCondition) -> bool {
    status == WorkflowExecutionStatus::Paused
        || (status != WorkflowExecutionStatus::Running
            && (condition == QueryRejectCondition::NotOpen
                || (condition == QueryRejectCondition::NotCompletedCleanly
                    && status != WorkflowExecutionStatus::Completed)))
}

fn response(
    namespace: String,
    key: &WorkflowKey,
    result: matching::QueryWorkflowResponse,
) -> api::QueryWorkflowResponse {
    let reason = if result.query_rejected.is_some() {
        "Query rejected"
    } else {
        "Query processed"
    };
    api::QueryWorkflowResponse {
        response: Some(workflow::QueryWorkflowResponse {
            query_result: result.query_result,
            query_rejected: result.query_rejected,
            link: Some(Link {
                variant: Some(link::Variant::Workflow(link::Workflow {
                    namespace,
                    workflow_id: key.workflow_id.clone(),
                    run_id: key.run_id.clone(),
                    reason: reason.into(),
                })),
            }),
        }),
    }
}

async fn dispatch(
    client: &Arc<dyn MatchingService>,
    input: matching::QueryWorkflowRequest,
    timeout: Option<std::time::Duration>,
) -> std::result::Result<matching::QueryWorkflowResponse, ServiceError> {
    let mut rpc = Request::new(input);
    temporal_common::headers::scope::propagate_current(rpc.metadata_mut());
    let reply = if let Some(timeout) = timeout {
        rpc.set_timeout(timeout);
        tokio::time::timeout(timeout, client.query_workflow(rpc))
            .await
            .map_err(|_| ServiceError::deadline_exceeded("query timed out"))?
    } else {
        client.query_workflow(rpc).await
    };
    Ok(reply?.into_inner())
}

struct StickyDispatch {
    shard: Weak<dyn ShardContext>,
    key: WorkflowKey,
    queue: String,
    started: i64,
    timeout: std::time::Duration,
    running: bool,
}

impl StickyDispatch {
    async fn clear_if_current(self) -> Result<()> {
        let Some(shard) = self.shard.upgrade().filter(|s| s.is_valid()) else {
            return Ok(());
        };
        let engine = shard.engine().await?;
        let api = engine
            .workflows()
            .ok_or_else(|| Error::unavailable("workflow engine not configured"))?;
        let mut lease = match api.running(&shard, self.key, None).await {
            Err(Error::Service(s)) if s.code() == Code::NotFound => return Ok(()),
            other => other?,
        };
        let state = lease.state().expect("loaded");
        let info = state.execution_info();
        let timeout = info
            .sticky_schedule_to_start_timeout
            .and_then(|d| std::time::Duration::try_from(d).ok());
        // A later completion can bind even the same queue name again.
        if info.session_state.is_none()
            && state.session_worker_queue().is_empty()
            && info.sticky_task_queue == self.queue
            && info.last_completed_workflow_task_started_event_id == self.started
            && timeout == Some(self.timeout)
        {
            state.clear_sticky_task_queue(StickyClearReason::ResetStickyTaskQueue);
        }
        lease.release()?;
        Ok(())
    }

    async fn send(
        self,
        client: Arc<dyn MatchingService>,
        request: matching::QueryWorkflowRequest,
    ) -> Result<Option<matching::QueryWorkflowResponse>> {
        match dispatch(&client, request, Some(self.timeout)).await {
            Ok(reply) => return Ok(Some(reply)),
            Err(e)
                if matches!(e.code(), Code::DeadlineExceeded | Code::Cancelled)
                    || matches!(e.kind(), ErrorKind::StickyWorkerUnavailable) => {}
            Err(e) => return Err(e.into()),
        }
        if self.running {
            tokio::time::timeout(std::time::Duration::from_secs(5), self.clear_if_current())
                .await
                .map_err(|_| ServiceError::deadline_exceeded("sticky reset timed out"))??;
        }
        Ok(None)
    }
}

impl WorkflowApi {
    /// `sticky_client` must not repeat requests, because the normal queue follows a sticky one that
    /// fails. `client` may, as long as the caller waits.
    pub async fn query_workflow(
        &self,
        input: api::QueryWorkflowRequest,
        sticky_client: &Arc<dyn MatchingService>,
        client: &Arc<dyn MatchingService>,
        config: &Arc<Collection>,
        deadline: Option<crate::time::Time>,
    ) -> Result<api::QueryWorkflowResponse> {
        validate_namespace(&input.namespace_id)?;
        let mut request = input
            .request
            .ok_or_else(|| Error::invalid_argument("Missing query request."))?;
        let query = request
            .query
            .clone()
            .ok_or_else(|| Error::invalid_argument("Missing query."))?;
        let mut key = key(input.namespace_id, request.execution.clone())?;
        let shard = self.shard()?;
        loop {
            let mut lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::High,
                )
                .await?
                .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                .await?;
            let state = lease.state().expect("loaded query state");
            key.run_id.clone_from(&state.execution_state().run_id);
            let namespace = state.namespace().name().to_owned();
            let status = state.execution_state().status();
            if rejected(status, request.query_reject_condition()) {
                lease.release()?;
                return Ok(response(
                    namespace,
                    &key,
                    matching::QueryWorkflowResponse {
                        query_rejected: Some(QueryRejected {
                            status: status as i32,
                        }),
                        ..Default::default()
                    },
                ));
            }
            let running = state.is_running();
            let completed = state.has_completed_any_workflow_task();
            if !running && !completed {
                lease.release()?;
                return Err(ServiceError::workflow_not_ready(
                    "Workflow execution closed before WorkflowTaskStarted event",
                )
                .into());
            }
            let info = state.execution_info();
            if !state.had_or_has_workflow_task()
                && !super::query_deadline::can_wait(info.execution_time.as_ref(), deadline)
            {
                lease.release()?;
                return Err(ServiceError::workflow_not_ready(
                    "Workflow task is not scheduled yet.",
                )
                .into());
            }
            if info.workflow_task_attempt >= 3 {
                lease.release()?;
                return Err(ServiceError::workflow_not_ready(
                    "Unable to query workflow due to Workflow Task in failed state.",
                )
                .into());
            }
            let active = state
                .namespace()
                .is_active_in(shard.services().clusters.current_cluster_name());
            if !completed
                || (running
                    && active
                    && (state.has_pending_workflow_task() || state.has_started_workflow_task()))
            {
                let registry = state.query_registry();
                if registry.buffered_ids().len() as i64
                    >= keys::MAX_BUFFERED_QUERY_COUNT.get(config).get()
                {
                    lease.release()?;
                    return Err(ServiceError::resource_exhausted(ResourceExhaustedCause::BusyWorkflow,ResourceExhaustedScope::Namespace,"consistent query buffer is full, this may be caused by too many queries and workflow not able to process query fast enough").into());
                }
                let mut wait = registry.buffer(query.clone());
                lease.release()?;
                match wait.wait().await {
                    QueryCompletion::Failed(e) => return Err(e),
                    QueryCompletion::Unblocked => continue,
                    QueryCompletion::Succeeded(answer) => {
                        if answer.result_type() == QueryResultType::Failed {
                            return Err(ServiceError::query_failed(
                                answer.error_message,
                                answer.failure,
                            )
                            .into());
                        }
                        return Ok(response(
                            namespace,
                            &key,
                            matching::QueryWorkflowResponse {
                                query_result: answer.answer,
                                query_rejected: None,
                            },
                        ));
                    }
                }
            }
            request.execution = Some(WorkflowExecution {
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
            });
            let normal = TaskQueue {
                name: info.task_queue.clone(),
                kind: TaskQueueKind::Normal as i32,
                ..Default::default()
            };
            let sticky = state.is_sticky_task_queue_set()
                && keys::ENABLE_STICKY_QUERY.get(config).value(&namespace);
            let session = info.session_state;
            let timeout = info
                .sticky_schedule_to_start_timeout
                .and_then(|d| std::time::Duration::try_from(d).ok());
            let mut dispatch_request = matching::QueryWorkflowRequest {
                namespace_id: key.namespace_id.clone(),
                query_request: Some(request),
                priority: info.priority.clone(),
                session_directive: state.session_directive(&state.current_task_queue()),
                task_queue: Some(state.current_task_queue()),
                version_directive: workflow_task_directive(WorkflowTaskVersioning {
                    inherited_build_id: &info.inherited_build_id,
                    assigned_build_id: &info.assigned_build_id,
                    stamp: info.most_recent_worker_version_stamp.as_ref(),
                    has_completed_workflow_task: completed,
                    behavior: state.effective_versioning_behavior(),
                    deployment: state.effective_deployment().as_ref(),
                    revision_number: state.versioning_revision_number(),
                    use_ramping_version: false,
                }),
                ..Default::default()
            };
            let started = info.last_completed_workflow_task_started_event_id;
            let queue = info.sticky_task_queue.clone();
            lease.release()?;
            let left = || super::query_deadline::remaining(deadline, chrono::Utc::now());
            if sticky && let Some(bound) = session {
                match dispatch(sticky_client, dispatch_request.clone(), left()).await {
                    Ok(result) => return Ok(response(namespace, &key, result)),
                    Err(e)
                        if !bound.exclusive_worker
                            && matches!(e.kind(), ErrorKind::StickyWorkerUnavailable) => {}
                    Err(e) => return Err(e.into()),
                }
            } else if sticky && let Some(timeout) = timeout {
                // Like Go's separate contexts, dispatch and cache cleanup survive
                // caller expiry. Only the caller may fall back to the normal queue.
                let attempt = StickyDispatch {
                    shard: self.shard.clone(),
                    key: key.clone(),
                    queue,
                    started,
                    timeout,
                    running,
                };
                let task = attempt.send(Arc::clone(sticky_client), dispatch_request.clone());
                let reply = tokio::spawn(temporal_common::headers::scope::scope(
                    temporal_common::headers::scope::current(),
                    task,
                ))
                .await
                .map_err(|e| Error::internal(e.to_string()))??;
                if let Some(result) = reply {
                    return Ok(response(namespace, &key, result));
                }
            }
            dispatch_request.task_queue = Some(normal);
            dispatch_request.session_directive = None;
            return Ok(response(
                namespace,
                &key,
                dispatch(client, dispatch_request, left()).await?,
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_unblock_unanswered_queries_after_the_last_workflow_task() {
        let registry = QueryRegistry::default();
        let mut answered = registry.buffer(Default::default());
        let mut late = registry.buffer(Default::default());
        let answer = WorkflowQueryResult {
            result_type: QueryResultType::Answered.into(),
            answer: Some(Default::default()),
            ..Default::default()
        };
        complete(
            &registry,
            [(answered.id().to_owned(), answer.clone())],
            true,
            i64::MAX,
        );
        assert_eq!(
            answered.wait().await,
            QueryCompletion::Succeeded(Box::new(answer))
        );
        assert_eq!(registry.buffered_ids(), [late.id()]);
        complete(&registry, [], false, i64::MAX);
        assert_eq!(late.wait().await, QueryCompletion::Unblocked);
        assert!(!registry.has_buffered());
    }

    #[tokio::test]
    async fn fail_queries_with_large_answers() {
        use temporal_proto::temporal::api::common::v1::{Payload, Payloads};
        let registry = QueryRegistry::default();
        let mut query = registry.buffer(Default::default());
        let payload = Payload {
            data: vec![0; 10].into(),
            ..Default::default()
        };
        let answer = WorkflowQueryResult {
            result_type: QueryResultType::Answered.into(),
            answer: Some(Payloads {
                payloads: vec![payload],
            }),
            ..Default::default()
        };
        complete(&registry, [(query.id().to_owned(), answer)], true, 10);
        assert!(matches!(query.wait().await, QueryCompletion::Failed(_)));
    }

    #[test]
    fn query_rejection_matches_close_status() {
        use QueryRejectCondition::{None, NotCompletedCleanly, NotOpen};
        use WorkflowExecutionStatus::{Completed, Failed, Paused, Running};
        assert!(!rejected(Running, NotOpen));
        assert!(rejected(Completed, NotOpen));
        assert!(!rejected(Completed, NotCompletedCleanly));
        assert!(rejected(Failed, NotCompletedCleanly));
        assert!(rejected(Paused, None));
    }
}
