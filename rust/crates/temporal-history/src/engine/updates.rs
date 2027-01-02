//! An admitted update lives in the run cache until a worker accepts or rejects
//! it. Publish acceptance and completion only after the history write commits.
use super::*;
use crate::workflow::event_loader::EventLoader;
use crate::workflow::update::{Limits, Registry, StoredUpdates, Update, WithEffects};
use temporal_common::error::ErrorKind;
use temporal_proto::temporal::api::common::v1::{Link, link};
use temporal_proto::temporal::api::enums::v1::{
    EventType, ResourceExhaustedCause, ResourceExhaustedScope, TaskQueueKind,
    UpdateWorkflowExecutionLifecycleStage as Stage,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::update::v1::{Request as UpdateRequest, UpdateRef};
use temporal_proto::temporal::api::workflowservice::v1 as public;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddWorkflowTaskRequest, matching_service_server::MatchingService,
};
use temporal_worker_versioning::capabilities::{WorkflowTaskVersioning, workflow_task_directive};

use temporal_dynamicconfig::keys;

mod multi;

fn update_identity(
    input: &public::UpdateWorkflowExecutionRequest,
) -> Result<(&UpdateRequest, &str)> {
    let request = input
        .request
        .as_ref()
        .ok_or_else(|| Error::invalid_argument("missing update"))?;
    let id = request
        .meta
        .as_ref()
        .map(|meta| meta.update_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Error::invalid_argument("missing update ID"))?;
    Ok((request, id))
}

/// Takes speculative workflow tasks for as long as the caller of the update waits.
#[derive(Clone, Copy)]
pub struct Matching<'a> {
    pub client: &'a dyn MatchingService,
    pub deadline: Option<crate::time::Time>,
}

struct PendingUpdate {
    update: Arc<Update>,
    event_namespace: String,
    attachment: Option<(String, EventType)>,
    was_completed: bool,
    reference: UpdateRef,
    stage: Stage,
    timeout: std::time::Duration,
    task: Option<AddWorkflowTaskRequest>,
    normal_queue: String,
    written: bool,
}

/// An update cannot repair a workflow task that keeps failing.
const FAILED_TASK_ATTEMPTS: i32 = 3;

/// Schedules a workflow task that only exists in memory, because the history does not need it if
/// the worker rejects the update. No transfer task brings it to Matching, so the caller must send
/// the returned request after it has released the workflow.
fn schedule_speculative(state: &mut MutableState) -> Result<AddWorkflowTaskRequest> {
    let task = state.add_workflow_task_scheduled(false, WorkflowTaskType::Speculative)?;
    if task.kind != WorkflowTaskType::Speculative {
        return Err(Error::unavailable("Workflow task state is inconsistent."));
    }
    let queue = state.current_task_queue();
    let (_, timeout) = state.task_queue_schedule_to_start_timeout(&queue.name);
    let key = state.workflow_key();
    let info = state.execution_info();
    Ok(AddWorkflowTaskRequest {
        namespace_id: key.namespace_id,
        execution: Some(WorkflowExecution {
            workflow_id: key.workflow_id,
            run_id: key.run_id,
        }),
        session_directive: state.session_directive(&queue),
        task_queue: Some(queue),
        scheduled_event_id: task.scheduled_event_id,
        schedule_to_start_timeout: Some(timeout.unwrap_or_default()),
        version_directive: workflow_task_directive(WorkflowTaskVersioning {
            inherited_build_id: &info.inherited_build_id,
            assigned_build_id: &info.assigned_build_id,
            stamp: info.most_recent_worker_version_stamp.as_ref(),
            has_completed_workflow_task: state.has_completed_any_workflow_task(),
            behavior: state.effective_versioning_behavior(),
            deployment: state.effective_deployment().as_ref(),
            revision_number: state.versioning_revision_number(),
            use_ramping_version: state.should_use_ramping_version(),
        }),
        priority: info.priority.clone(),
        stamp: task.stamp,
        ..Default::default()
    })
}

async fn add_to_matching(
    shard: &dyn ShardContext,
    client: Matching<'_>,
    request: &AddWorkflowTaskRequest,
) -> Result<()> {
    let mut rpc = tonic::Request::new(AddWorkflowTaskRequest {
        clock: Some(shard.new_vector_clock()?),
        ..request.clone()
    });
    temporal_common::headers::scope::propagate_current(rpc.metadata_mut());
    // The client does not start a further attempt that the caller would not wait for.
    if let Some(left) = super::query_deadline::remaining(client.deadline, chrono::Utc::now()) {
        rpc.set_timeout(left);
    }
    let answer = client.client.add_workflow_task(rpc).await;
    answer.map_err(ServiceError::from)?;
    Ok(())
}

/// Finds or admits the update, returning a speculative task or an attachment write.
async fn admit(
    state: &mut MutableState,
    registry: &Registry,
    events: &EventLoader,
    id: &str,
    request: &UpdateRequest,
) -> Result<(Arc<Update>, Option<AddWorkflowTaskRequest>, bool, bool)> {
    if !state.is_running() {
        // The same request gets the same answer after the end of the workflow.
        let update = registry.find(&StoredUpdates { state, events }, id).await;
        let closed = || Error::not_found("workflow execution already completed");
        return Ok((update.ok_or_else(closed)?, None, false, false));
    }
    if state.is_paused() {
        return Err(ServiceError::failed_precondition(
            "Workflow is paused. Cannot update the workflow.",
        )
        .into());
    }
    if state.execution_info().workflow_task_attempt >= FAILED_TASK_ATTEMPTS {
        return Err(ServiceError::workflow_not_ready(
            "Unable to perform workflow execution update due to Workflow Task in failed state.",
        )
        .into());
    }
    if state.is_workflow_close_attempted() && state.has_started_workflow_task() {
        return Err(ServiceError::resource_exhausted(
            ResourceExhaustedCause::BusyWorkflow,
            ResourceExhaustedScope::Namespace,
            "workflow operation can not be applied because workflow is closing",
        )
        .into());
    }
    if !request.completion_callbacks.is_empty() && state.stores_update_callbacks() {
        let update = registry.find(&StoredUpdates { state, events }, id).await;
        let pending = registry.in_flight_callbacks()?;
        if let Some(update) = update
            && (update.is_completed()
                || state.has_update_attachment(id, &request.request_id)?
                || pending
                    .iter()
                    .any(|item| item.update_id == id && item.request_id == request.request_id))
        {
            return Ok((update, None, false, false));
        }
        state.validate_update_registration(request, &pending)?;
    }
    let (update, existed) = registry
        .find_or_create(&StoredUpdates { state, events }, id)
        .await?;
    let mut effects = WriteEffects::default();
    if existed {
        let written = update.attach_callbacks(
            request,
            &mut WithEffects {
                state,
                effects: &mut effects.0,
            },
        )?;
        effects.0.apply();
        return Ok((update, None, written, false));
    }
    let buffered = state.has_started_workflow_task();
    update.admit(
        request,
        &mut WithEffects {
            state,
            effects: &mut effects.0,
        },
    )?;
    effects.0.apply();
    // A scheduled workflow task takes the update along. After a started one there is a new task.
    let task = if state.has_pending_workflow_task() {
        None
    } else {
        Some(schedule_speculative(state)?)
    };
    Ok((update, task, false, buffered))
}

fn is_concurrent_limit(error: &Error) -> bool {
    matches!(error, Error::Service(e) if matches!(
        e.kind(),
        ErrorKind::ResourceExhausted(detail)
            if detail.cause() == ResourceExhaustedCause::ConcurrentLimit
    ))
}

pub(super) fn loader(shard: &dyn ShardContext) -> EventLoader {
    EventLoader {
        cache: shard.event_cache().clone(),
        shard_id: shard.shard_id(),
        shard_uuid: shard.owner().to_owned(),
    }
}

impl WorkflowApi {
    /// Only logs an error. The task then times out in memory and a normal one follows it, which
    /// may still be in time for the caller.
    async fn dispatch_speculative(
        &self,
        shard: &dyn ShardContext,
        client: Matching<'_>,
        mut request: AddWorkflowTaskRequest,
        normal_queue: String,
    ) {
        let mut result = add_to_matching(shard, client, &request).await;
        if matches!(&result, Err(Error::Service(e)) if matches!(e.kind(), ErrorKind::StickyWorkerUnavailable))
        {
            let normal = TaskQueue {
                name: normal_queue,
                kind: TaskQueueKind::Normal as i32,
                ..Default::default()
            };
            let sticky = request.task_queue.replace(normal).unwrap_or_default();
            result = Ok(());
            if request.session_directive.take().is_some() {
                // This write turns the speculative task into a normal one.
                let execution = request.execution.clone();
                result = self
                    .unbind_from_dead_worker(&request.namespace_id, execution, &sticky.name)
                    .await;
            }
            if result.is_ok() {
                result = add_to_matching(shard, client, &request).await;
            }
        }
        if let Err(error) = result {
            tracing::warn!(
                %error,
                execution = ?request.execution,
                "Unable to add WorkflowTask directly to matching."
            );
        }
    }

    pub(super) fn update_registry<'a>(
        &self,
        lease: &'a mut Lease,
        shard: &dyn ShardContext,
        events: &EventLoader,
    ) -> (&'a mut MutableState, &'a Registry) {
        let namespace = lease.state().expect("loaded").namespace().name().to_owned();
        let config = self.dynamic.clone();
        lease
            .with_updates(
                events,
                shard.services().metrics.clone(),
                Box::new(move || Limits {
                    total: keys::WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES
                        .get(&config)
                        .value(&namespace),
                    in_flight: keys::WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATES
                        .get(&config)
                        .value(&namespace),
                    in_flight_size: keys::WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATE_PAYLOADS
                        .get(&config)
                        .value(&namespace),
                    suggest_continue_as_new:
                        keys::WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES_SUGGEST_CONTINUE_AS_NEW_THRESHOLD
                            .get(&config)
                            .value(&namespace),
                }),
            )
            .expect("loaded")
    }

    pub async fn update_workflow_execution(
        &self,
        req: api::UpdateWorkflowExecutionRequest,
        client: Matching<'_>,
    ) -> Result<api::UpdateWorkflowExecutionResponse> {
        let input = req
            .request
            .ok_or_else(|| Error::invalid_argument("missing update request"))?;
        let key = key(req.namespace_id, input.workflow_execution.clone())?;
        update_identity(&input)?;
        let shard = self.shard()?;
        let lease = self.request_lease(&shard, key).await?;
        self.update_locked(&shard, lease, &input, client).await
    }

    async fn prepare_update(
        &self,
        shard: &dyn ShardContext,
        mut lease: Lease,
        input: &public::UpdateWorkflowExecutionRequest,
    ) -> Result<(Lease, PendingUpdate)> {
        let (request, id) = update_identity(input)?;
        let stage = input
            .wait_policy
            .as_ref()
            .map_or(Stage::Completed, |p| p.lifecycle_stage());
        let events = loader(shard);
        let (state, registry) = self.update_registry(&mut lease, shard, &events);
        let timeout = keys::HISTORY_LONG_POLL_EXPIRATION_INTERVAL
            .get(&self.dynamic)
            .value(state.namespace().name())
            .to_std();
        if !input.first_execution_run_id.is_empty()
            && input.first_execution_run_id != state.execution_info().first_execution_run_id
        {
            return Err(Error::not_found("Workflow execution not found"));
        }
        let run = state.workflow_key();
        let reference = UpdateRef {
            workflow_execution: Some(WorkflowExecution {
                workflow_id: run.workflow_id,
                run_id: run.run_id,
            }),
            update_id: id.to_owned(),
        };
        let normal_queue = state.execution_info().task_queue.clone();
        let first_input = state.has_started_workflow_task()
            && !registry.has_outgoing_messages(false)
            && state.first_heartbeat_input().is_none();
        let (update, task, written, buffered) =
            match admit(state, registry, &events, id, request).await {
                Ok(admitted) => admitted,
                Err(error) => {
                    // Keep existing waiters only on a clean run. A new start is still
                    // dirty and must be discarded without masking the limit error.
                    if is_concurrent_limit(&error) && !state.is_dirty() {
                        lease.release()?;
                    }
                    return Err(error);
                }
            };
        // Capture while the lease still protects attachment metadata. A new
        // request after completion cannot attach and must use the event ID.
        let was_completed = update.is_completed();
        let request_id = &request.request_id;
        let attachment = if request_id.is_empty() || request.completion_callbacks.is_empty() {
            None
        } else {
            match state.update_attachment_event(id, request_id) {
                Ok(Some(kind)) => Some((request_id.clone(), kind)),
                Ok(None) if !was_completed => {
                    Some((request_id.clone(), update.event_link_type(request_id)))
                }
                // A failed lookup must not produce an unresolvable request link.
                _ => None,
            }
        };
        let notify = first_input && registry.has_outgoing_messages(false);
        if buffered || notify {
            lease.admitted_update(shard.services().metrics.clone(), notify);
        }
        Ok((
            lease,
            PendingUpdate {
                update,
                event_namespace: input.namespace.clone(),
                attachment,
                was_completed,
                reference,
                stage,
                timeout,
                task,
                normal_queue,
                written,
            },
        ))
    }

    async fn update_locked(
        &self,
        shard: &Arc<dyn ShardContext>,
        lease: Lease,
        input: &public::UpdateWorkflowExecutionRequest,
        client: Matching<'_>,
    ) -> Result<api::UpdateWorkflowExecutionResponse> {
        let (lease, pending) = self.prepare_update(shard.as_ref(), lease, input).await?;
        if pending.written {
            self.persist_update(shard, lease).await?;
        } else {
            lease.release()?;
        }
        self.finish_update(shard.as_ref(), pending, client).await
    }

    async fn finish_update(
        &self,
        shard: &dyn ShardContext,
        pending: PendingUpdate,
        client: Matching<'_>,
    ) -> Result<api::UpdateWorkflowExecutionResponse> {
        let PendingUpdate {
            update,
            event_namespace,
            attachment,
            was_completed,
            reference,
            stage,
            timeout,
            task,
            normal_queue,
            ..
        } = pending;
        if let Some(task) = task {
            self.dispatch_speculative(shard, client, task, normal_queue)
                .await;
        }
        let status = update.wait_lifecycle_stage(stage, timeout, None).await?;
        let link = reference.workflow_execution.as_ref().and_then(|execution| {
            if !matches!(status.stage, Stage::Accepted | Stage::Completed) {
                return None;
            }
            let id = update.accepted_event_id();
            if id == EMPTY_EVENT_ID && !was_completed && status.stage == Stage::Completed {
                return Some(Link {
                    variant: Some(link::Variant::Workflow(link::Workflow {
                        namespace: event_namespace,
                        workflow_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                        reason: "Update rejected".into(),
                    })),
                });
            }
            if let Some((request, kind)) = attachment {
                return Some(start::request_id_link(
                    &event_namespace,
                    &execution.workflow_id,
                    &execution.run_id,
                    &request,
                    kind,
                ));
            }
            if id == EMPTY_EVENT_ID {
                return None;
            }
            Some(start::history_link(
                &event_namespace,
                &execution.workflow_id,
                &execution.run_id,
                id,
                EventType::WorkflowExecutionUpdateAccepted,
            ))
        });
        Ok(api::UpdateWorkflowExecutionResponse {
            response: Some(public::UpdateWorkflowExecutionResponse {
                update_ref: Some(reference),
                stage: status.stage as i32,
                outcome: status.outcome,
                propagated_nexus_serialization_context: update.nexus_context(),
                link,
            }),
        })
    }

    pub async fn poll_workflow_execution_update(
        &self,
        req: api::PollWorkflowExecutionUpdateRequest,
    ) -> Result<api::PollWorkflowExecutionUpdateResponse> {
        let input = req
            .request
            .ok_or_else(|| Error::invalid_argument("missing poll request"))?;
        let mut reference = input
            .update_ref
            .ok_or_else(|| Error::invalid_argument("missing update reference"))?;
        let key = key(req.namespace_id, reference.workflow_execution.take())?;
        let stage = input
            .wait_policy
            .map_or(Stage::Unspecified, |p| p.lifecycle_stage());
        let shard = self.shard()?;
        let mut lease = self.located(&shard, key, None).await?;
        let events = loader(shard.as_ref());
        let (state, registry) = self.update_registry(&mut lease, shard.as_ref(), &events);
        let timeout = keys::HISTORY_LONG_POLL_EXPIRATION_INTERVAL
            .get(&self.dynamic)
            .value(state.namespace().name())
            .to_std();
        let run = state.workflow_key();
        reference.workflow_execution = Some(WorkflowExecution {
            workflow_id: run.workflow_id,
            run_id: run.run_id,
        });
        let update = registry
            .find(
                &StoredUpdates {
                    state,
                    events: &events,
                },
                &reference.update_id,
            )
            .await;
        lease.release()?;
        let update = update.ok_or_else(|| {
            let id = temporal_common::go::strconv::quote(&reference.update_id);
            Error::not_found(format!("update {id} not found"))
        })?;
        let status = update.wait_lifecycle_stage(stage, timeout, None).await?;
        Ok(api::PollWorkflowExecutionUpdateResponse {
            response: Some(public::PollWorkflowExecutionUpdateResponse {
                update_ref: Some(reference),
                stage: status.stage as i32,
                outcome: status.outcome,
                propagated_nexus_serialization_context: update.nexus_context(),
            }),
        })
    }
}
