//! Start a workflow using the same current-record condition as Go. The
//! database decides which competing starter won, even across shard handoff.
use temporal_persistence::PersistenceError;
use temporal_persistence::types::CreateWorkflowMode;
use temporal_proto::temporal::api::common::v1::{Link, link};
use temporal_proto::temporal::api::enums::v1::{
    EventType, WorkflowExecutionStatus as Status, WorkflowIdConflictPolicy as Conflict,
    WorkflowIdReusePolicy as Reuse,
};
use temporal_proto::temporal::api::errordetails::v1::WorkflowExecutionAlreadyStartedFailure;
use uuid::Uuid;

use super::*;
use crate::time::{Duration, from_proto_duration, to_proto_duration};

impl WorkflowApi {
    pub async fn start_workflow_execution(
        &self,
        mut input: api::StartWorkflowExecutionRequest,
    ) -> Result<api::StartWorkflowExecutionResponse> {
        validate_namespace(&input.namespace_id)?;
        let request = input
            .start_request
            .as_mut()
            .ok_or_else(|| Error::invalid_argument("Missing start request."))?;
        if request.workflow_id.is_empty() || request.request_id.is_empty() {
            return Err(Error::invalid_argument(
                "Workflow ID and request ID are required.",
            ));
        }
        if request
            .task_queue
            .as_ref()
            .is_none_or(|q| q.name.is_empty())
            || request
                .workflow_type
                .as_ref()
                .is_none_or(|t| t.name.is_empty())
        {
            return Err(Error::invalid_argument(
                "Workflow type and task queue are required.",
            ));
        }
        let execution_timeout = from_proto_duration(request.workflow_execution_timeout.as_ref());
        let mut run_timeout = from_proto_duration(request.workflow_run_timeout.as_ref());
        let mut task_timeout = from_proto_duration(request.workflow_task_timeout.as_ref());
        if [execution_timeout, run_timeout, task_timeout]
            .into_iter()
            .any(|d| d < Duration::ZERO)
        {
            return Err(Error::invalid_argument("Negative workflow timeout"));
        }
        if execution_timeout > Duration::ZERO
            && (run_timeout.is_zero() || run_timeout > execution_timeout)
        {
            run_timeout = execution_timeout;
            request.workflow_run_timeout = Some(to_proto_duration(run_timeout));
        }
        if task_timeout.is_zero() {
            task_timeout = Duration::from_secs(10);
        }
        if run_timeout > Duration::ZERO {
            task_timeout = task_timeout.min(run_timeout);
        }
        request.workflow_task_timeout = Some(to_proto_duration(
            task_timeout.min(Duration::from_secs(120)),
        ));
        let workflow_id = request.workflow_id.clone();
        let request_id = request.request_id.clone();
        let conflict = request.workflow_id_conflict_policy();
        let reuse = request.workflow_id_reuse_policy();
        let shard = self.shard()?;
        let namespace = shard
            .services()
            .namespaces
            .by_id(&input.namespace_id)
            .await?;
        let cluster = shard.current_cluster_name();
        if namespace.active_cluster_name() != cluster {
            return Err(ServiceError::namespace_not_active(
                namespace.name(),
                &cluster,
                namespace.active_cluster_name(),
            )
            .into());
        }
        let current = WorkflowKey::new(&input.namespace_id, &workflow_id, "");
        let pointer = self
            .cache
            .acquire(current, workflow_archetype_id(), Priority::High)
            .await?;
        let run_id = Uuid::new_v4().to_string();
        let mut mode = CreateWorkflowMode::BrandNew;
        let mut previous_run_id = String::new();
        let mut previous_last_write_version = 0;
        let mut response = loop {
            let execution = WorkflowExecution {
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
            };
            let mut state = MutableState::new(
                shard.clone(),
                (self.settings)(&input.namespace_id),
                namespace.clone(),
                &workflow_id,
                &run_id,
                shard.now(),
            );
            let event = state.add_workflow_execution_started(&execution, &input)?;
            if input.parent_execution_info.is_none() {
                state.add_first_workflow_task_scheduled(None, &event, false)?;
            }
            state.create_history_branch()?;
            let mut lease = self
                .cache
                .acquire(
                    state.workflow_key(),
                    workflow_archetype_id(),
                    Priority::High,
                )
                .await?;
            lease.install(state)?;
            let write = Write::Create {
                mode,
                previous_run_id,
                previous_last_write_version,
                check_run_already_exists: false,
            };
            let result = lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await;
            let existing = match result {
                Ok(lease) => {
                    lease.release()?;
                    break api::StartWorkflowExecutionResponse {
                        run_id: run_id.clone(),
                        first_execution_run_id: run_id.clone(),
                        started: true,
                        status: Status::Running as i32,
                        ..Default::default()
                    };
                }
                Err(Error::Persistence(PersistenceError::CurrentWorkflowConditionFailed(
                    existing,
                ))) if mode == CreateWorkflowMode::BrandNew => existing,
                Err(err) => return Err(err),
            };
            let retry = existing.request_ids.get(&request_id);
            let running = matches!(
                Status::try_from(existing.status),
                Ok(Status::Running | Status::Paused)
            );
            if retry.is_some() || running && conflict == Conflict::UseExisting {
                break api::StartWorkflowExecutionResponse {
                    run_id: existing.run_id,
                    first_execution_run_id: existing.first_execution_run_id,
                    status: existing.status,
                    started: retry.is_some_and(|info| {
                        info.event_type == EventType::WorkflowExecutionStarted as i32
                    }),
                    ..Default::default()
                };
            }
            if running && conflict == Conflict::TerminateExisting {
                return Err(Error::NotPorted("terminate existing workflow on start"));
            }
            let failed = matches!(
                Status::try_from(existing.status),
                Ok(Status::Failed | Status::Canceled | Status::Terminated | Status::TimedOut)
            );
            if !running
                && (matches!(reuse, Reuse::Unspecified | Reuse::AllowDuplicate)
                    || reuse == Reuse::AllowDuplicateFailedOnly && failed)
            {
                if existing.last_write_version > namespace.failover_version() {
                    return Err(Error::unavailable("namespace version is stale"));
                }
                previous_run_id = existing.run_id;
                previous_last_write_version = existing.last_write_version;
                mode = CreateWorkflowMode::UpdateCurrent;
                continue;
            }
            let start_request_id = existing
                .request_ids
                .iter()
                .find(|(_, info)| info.event_type == EventType::WorkflowExecutionStarted as i32)
                .map(|(id, _)| id.clone())
                .unwrap_or_default();
            return Err(ServiceError::workflow_execution_already_started(
                "Workflow execution is already running.",
                WorkflowExecutionAlreadyStartedFailure {
                    run_id: existing.run_id,
                    first_execution_run_id: existing.first_execution_run_id,
                    start_request_id,
                },
            )
            .into());
        };
        pointer.release()?;
        response.clock = Some(shard.new_vector_clock()?);
        if response.started {
            response.link = Some(Link {
                variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
                    namespace: namespace.name().to_owned(),
                    workflow_id,
                    run_id: response.run_id.clone(),
                    reference: Some(link::workflow_event::Reference::EventRef(
                        link::workflow_event::EventReference {
                            event_id: 1,
                            event_type: EventType::WorkflowExecutionStarted as i32,
                        },
                    )),
                })),
            });
        }
        Ok(response)
    }
}
