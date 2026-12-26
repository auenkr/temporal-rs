//! Both persisted batch workflow names dispatch to Go's BatchWorkflowProtobuf.

mod reset;
mod targets;

use std::time::Duration;

use anyhow::{Context, bail, ensure};
use prost::{Message, Name};
use serde::{Deserialize, Serialize};
use temporal_common::payload::{ENCODING, MESSAGE_TYPE, encoding};
use temporal_proto::temporal::server::api::batch::v1::BatchOperationInput;
use temporalio_common::protos::{
    coresdk::{
        activity_result::activity_resolution::Status,
        workflow_activation::{InitializeWorkflow, ResolveActivity},
        workflow_commands::{
            CompleteWorkflowExecution, FailWorkflowExecution, ModifyWorkflowProperties,
            ScheduleActivity, workflow_command::Variant as Command,
        },
    },
    temporal::api::common::v1::{Memo, Payload, RetryPolicy},
};

pub const NAMES: [&str; 2] = [
    "temporal-sys-batch-workflow",
    "temporal-sys-batch-workflow-protobuf",
];

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Progress {
    pub page_token: Option<String>,
    pub current_page: i64,
    pub total_estimate: i64,
    pub success_count: i64,
    pub error_count: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Stats {
    num_success: i64,
    num_failure: i64,
}

pub fn schedule(start: InitializeWorkflow, seq: u32, queue: &str) -> anyhow::Result<Command> {
    let [mut payload]: [Payload; 1] = start
        .arguments
        .try_into()
        .map_err(|_| anyhow::anyhow!("expected one batch input"))?;
    let wire = payload
        .metadata
        .get(ENCODING)
        .context("missing batch input encoding")?;
    let mut input: BatchOperationInput = if wire.as_slice() == encoding::PROTO_JSON.as_bytes() {
        temporal_persistence::serialization::json::decode(&payload.data, false)?
    } else {
        ensure!(
            wire.as_slice() == encoding::PROTO.as_bytes(),
            "expected protobuf batch input"
        );
        BatchOperationInput::decode(payload.data.as_slice())?
    };
    if input.attempts_on_retryable_error < 1 {
        input.attempts_on_retryable_error = 50;
    }
    let timeout = input.activity_heartbeat_timeout.as_ref().map_or(0, |d| {
        i128::from(d.seconds) * 1_000_000_000 + i128::from(d.nanos)
    });
    let heartbeat = if timeout <= 0 {
        input.activity_heartbeat_timeout = Some(Default::default());
        input.activity_heartbeat_timeout.as_mut().unwrap().seconds = 10;
        Duration::from_secs(10)
    } else {
        Duration::from_nanos(timeout.min(i128::from(i64::MAX)) as u64)
    };
    // Both frontends may submit JSON protobuf. The worker's PreferProtoDataConverter
    // always serializes activity arguments as binary protobuf.
    payload
        .metadata
        .insert(ENCODING.to_owned(), encoding::PROTO.as_bytes().to_vec());
    payload.metadata.insert(
        MESSAGE_TYPE.to_owned(),
        BatchOperationInput::full_name().into_bytes(),
    );
    payload.data = input.encode_to_vec();
    Ok(Command::ScheduleActivity(ScheduleActivity {
        seq,
        activity_id: seq.to_string(),
        activity_type: "BatchActivityWithProtobuf".into(),
        task_queue: queue.to_owned(),
        arguments: vec![payload],
        schedule_to_start_timeout: Some(Duration::from_secs(300).try_into()?),
        start_to_close_timeout: Some(Duration::from_secs(20 * 365 * 24 * 3600).try_into()?),
        heartbeat_timeout: Some(heartbeat.try_into()?),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(Duration::from_secs(10).try_into()?),
            backoff_coefficient: 1.7,
            maximum_interval: Some(Duration::from_secs(300).try_into()?),
            ..Default::default()
        }),
        do_not_eagerly_execute: true,
        ..Default::default()
    }))
}

pub fn resolve(activity: ResolveActivity) -> anyhow::Result<Vec<Command>> {
    match activity
        .result
        .and_then(|v| v.status)
        .context("missing batch result")?
    {
        Status::Completed(success) => {
            let result = success.result.context("missing heartbeat details")?;
            let progress: Progress = serde_json::from_slice(&result.data)?;
            let stats = Payload {
                metadata: [(ENCODING.to_owned(), encoding::JSON.as_bytes().to_vec())].into(),
                data: serde_json::to_vec(&Stats {
                    num_success: progress.success_count,
                    num_failure: progress.error_count,
                })?,
                ..Default::default()
            };
            Ok(vec![
                Command::ModifyWorkflowProperties(ModifyWorkflowProperties {
                    upserted_memo: Some(Memo {
                        fields: [("batch_operation_stats".to_owned(), stats)].into(),
                    }),
                }),
                Command::CompleteWorkflowExecution(CompleteWorkflowExecution {
                    result: Some(result),
                }),
            ])
        }
        Status::Cancelled(_) => Ok(vec![Command::CancelWorkflowExecution(Default::default())]),
        Status::Failed(error) => Ok(vec![Command::FailWorkflowExecution(
            FailWorkflowExecution {
                failure: error.failure,
            },
        )]),
        Status::Backoff(_) => bail!("unexpected local batch activity backoff"),
    }
}

use base64::{Engine, engine::general_purpose::STANDARD};
use futures::{StreamExt, stream};
use temporal_common::quotas::{DynamicRateLimiter, RateLimiter};
use temporalio_common::error::ApplicationFailure;
use temporalio_common::protos::temporal::api::{
    common::v1::WorkflowExecution,
    workflowservice::v1::{self as api, start_batch_operation_request::Operation},
};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use tonic::{Code, IntoRequest};

fn reject(message: &'static str) -> ActivityError {
    ActivityError::application(ApplicationFailure::non_retryable(message))
}

fn visibility_error(error: tonic::Status) -> ActivityError {
    if error.code() == Code::InvalidArgument {
        ActivityError::application(ApplicationFailure::non_retryable(error))
    } else {
        error.into()
    }
}

async fn apply(
    client: &temporalio_client::Connection,
    request: &api::StartBatchOperationRequest,
    execution: &WorkflowExecution,
) -> Result<(), tonic::Status> {
    let namespace = request.namespace.clone();
    let workflow_execution = Some(execution.clone());
    let request_id = |action: &str, signal: Option<&str>| {
        let mut key = format!(
            "{}:{action}:{}:{}",
            request.job_id, execution.workflow_id, execution.run_id
        );
        if let Some(signal) = signal {
            key.push(':');
            key.push_str(signal);
        }
        uuid::Uuid::new_v5(&uuid::Uuid::nil(), key.as_bytes()).to_string()
    };
    match request.operation.as_ref() {
        Some(Operation::TerminateActivitiesOperation(op)) => {
            client
                .workflow_service()
                .terminate_activity_execution(
                    api::TerminateActivityExecutionRequest {
                        namespace,
                        activity_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                        request_id: request_id("terminate-activity", None),
                        identity: op.identity.clone(),
                        reason: op.reason.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::CancelActivitiesOperation(op)) => {
            client
                .workflow_service()
                .request_cancel_activity_execution(
                    api::RequestCancelActivityExecutionRequest {
                        namespace,
                        activity_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                        request_id: request_id("cancel-activity", None),
                        identity: op.identity.clone(),
                        reason: op.reason.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::DeleteActivitiesOperation(_)) => {
            client
                .workflow_service()
                .delete_activity_execution(
                    api::DeleteActivityExecutionRequest {
                        namespace,
                        activity_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::TerminateNexusOperationsOperation(op)) => {
            client
                .workflow_service()
                .terminate_nexus_operation_execution(
                    api::TerminateNexusOperationExecutionRequest {
                        namespace,
                        operation_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                        request_id: request_id("terminate-nexus-operation", None),
                        identity: op.identity.clone(),
                        reason: op.reason.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::CancelNexusOperationsOperation(op)) => {
            client
                .workflow_service()
                .request_cancel_nexus_operation_execution(
                    api::RequestCancelNexusOperationExecutionRequest {
                        namespace,
                        operation_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                        request_id: request_id("cancel-nexus-operation", None),
                        identity: op.identity.clone(),
                        reason: op.reason.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::DeleteNexusOperationsOperation(_)) => {
            client
                .workflow_service()
                .delete_nexus_operation_execution(
                    api::DeleteNexusOperationExecutionRequest {
                        namespace,
                        operation_id: execution.workflow_id.clone(),
                        run_id: execution.run_id.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::ResetOperation(op)) => {
            reset::run(client, request, execution, op).await?;
        }
        Some(Operation::UpdateWorkflowOptionsOperation(op)) => {
            client
                .workflow_service()
                .update_workflow_execution_options(
                    api::UpdateWorkflowExecutionOptionsRequest {
                        namespace,
                        workflow_execution,
                        identity: op.identity.clone(),
                        workflow_execution_options: op.workflow_execution_options.clone(),
                        update_mask: op.update_mask.clone(),
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::UnpauseActivitiesOperation(op)) => {
            use api::unpause_activity_request::Activity;
            use temporalio_common::protos::temporal::api::batch::v1::batch_operation_unpause_activities::Activity as Source;
            let activity = Some(match op.activity.as_ref() {
                Some(Source::Type(name)) => Activity::Type(name.clone()),
                Some(Source::MatchAll(_)) => Activity::UnpauseAll(true),
                None => return Err(tonic::Status::invalid_argument("missing activity selector")),
            });
            client
                .workflow_service()
                .unpause_activity(
                    api::UnpauseActivityRequest {
                        namespace,
                        execution: workflow_execution,
                        activity,
                        identity: op.identity.clone(),
                        reset_attempts: op.reset_attempts,
                        reset_heartbeat: op.reset_heartbeat,
                        jitter: op.jitter,
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::ResetActivitiesOperation(op)) => {
            use api::reset_activity_request::Activity;
            use temporalio_common::protos::temporal::api::batch::v1::batch_operation_reset_activities::Activity as Source;
            let activity = Some(match op.activity.as_ref() {
                Some(Source::Type(name)) => Activity::Type(name.clone()),
                Some(Source::MatchAll(_)) => Activity::MatchAll(true),
                None => return Err(tonic::Status::invalid_argument("missing activity selector")),
            });
            client
                .workflow_service()
                .reset_activity(
                    api::ResetActivityRequest {
                        namespace,
                        execution: workflow_execution,
                        activity,
                        identity: op.identity.clone(),
                        reset_heartbeat: op.reset_heartbeat,
                        jitter: op.jitter,
                        keep_paused: op.keep_paused,
                        restore_original_options: op.restore_original_options,
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::UpdateActivityOptionsOperation(op)) => {
            use api::update_activity_options_request::Activity;
            use temporalio_common::protos::temporal::api::batch::v1::batch_operation_update_activity_options::Activity as Source;
            let activity = Some(match op.activity.as_ref() {
                Some(Source::Type(name)) => Activity::Type(name.clone()),
                Some(Source::MatchAll(_)) => Activity::MatchAll(true),
                None => return Err(tonic::Status::invalid_argument("missing activity selector")),
            });
            client
                .workflow_service()
                .update_activity_options(
                    api::UpdateActivityOptionsRequest {
                        namespace,
                        execution: workflow_execution,
                        activity,
                        identity: op.identity.clone(),
                        update_mask: op.update_mask.clone(),
                        activity_options: op.activity_options.clone(),
                        restore_original: op.restore_original,
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::TerminationOperation(op)) => {
            client
                .workflow_service()
                .terminate_workflow_execution(
                    api::TerminateWorkflowExecutionRequest {
                        namespace,
                        workflow_execution,
                        reason: request.reason.clone(),
                        identity: op.identity.clone(),
                        details: op.details.clone(),
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::CancellationOperation(op)) => {
            client
                .workflow_service()
                .request_cancel_workflow_execution(
                    api::RequestCancelWorkflowExecutionRequest {
                        namespace,
                        workflow_execution,
                        reason: request.reason.clone(),
                        identity: op.identity.clone(),
                        request_id: request_id("cancel", None),
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::SignalOperation(op)) => {
            client
                .workflow_service()
                .signal_workflow_execution(
                    api::SignalWorkflowExecutionRequest {
                        namespace,
                        workflow_execution,
                        signal_name: op.signal.clone(),
                        input: op.input.clone(),
                        header: op.header.clone(),
                        identity: op.identity.clone(),
                        request_id: request_id("signal", Some(&op.signal)),
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await?;
        }
        Some(Operation::DeletionOperation(_)) => {
            client
                .workflow_service()
                .delete_workflow_execution(
                    api::DeleteWorkflowExecutionRequest {
                        namespace,
                        workflow_execution,
                    }
                    .into_request(),
                )
                .await?;
        }
        _ => {
            return Err(tonic::Status::invalid_argument(
                "unsupported workflow batch operation",
            ));
        }
    }
    Ok(())
}

#[allow(deprecated)]
pub async fn execute(
    ctx: ActivityContext,
    input: BatchOperationInput,
    namespace: &str,
    namespace_id: &str,
    frontend: &temporalio_client::Connection,
    max_rps: f64,
    default_concurrency: usize,
    page_size: i32,
) -> Result<Progress, ActivityError> {
    if input.admin_request.is_some() {
        return Err(reject("admin batches require the system namespace worker"));
    }
    let request = input
        .request
        .ok_or_else(|| reject("missing batch request"))?;
    // The server activity envelope uses server bindings. Cross into the
    // official SDK once, before selecting the public batch operation.
    let mut request = api::StartBatchOperationRequest::decode(request.encode_to_vec().as_slice())
        .map_err(|_| reject("invalid batch request"))?;
    if input.namespace_id != namespace_id || request.namespace != namespace {
        return Err(reject("namespace mismatch"));
    }
    let target_kind = targets::Kind::from(
        request
            .operation
            .as_ref()
            .ok_or_else(|| reject("missing batch operation"))?,
    );
    let running_only = match request.operation.as_ref() {
        Some(
            Operation::TerminateActivitiesOperation(_)
            | Operation::CancelActivitiesOperation(_)
            | Operation::TerminateNexusOperationsOperation(_)
            | Operation::CancelNexusOperationsOperation(_),
        ) => true,
        Some(
            Operation::DeleteActivitiesOperation(_) | Operation::DeleteNexusOperationsOperation(_),
        ) => false,
        Some(
            Operation::TerminationOperation(_)
            | Operation::CancellationOperation(_)
            | Operation::SignalOperation(_),
        ) => true,
        Some(
            Operation::UpdateWorkflowOptionsOperation(_)
            | Operation::UnpauseActivitiesOperation(_)
            | Operation::ResetActivitiesOperation(_)
            | Operation::UpdateActivityOptionsOperation(_),
        ) => true,
        Some(Operation::DeletionOperation(_) | Operation::ResetOperation(_)) => false,
        _ => return Err(reject("unsupported workflow batch operation")),
    };
    let query = if !request.visibility_query.is_empty() && running_only {
        format!(
            "({}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')",
            request.visibility_query
        )
    } else {
        request.visibility_query.clone()
    };
    let explicit = if request.target_executions.is_empty() {
        std::mem::take(&mut request.executions)
    } else {
        std::mem::take(&mut request.target_executions)
            .into_iter()
            .map(|target| WorkflowExecution {
                workflow_id: target.business_id,
                run_id: target.run_id,
            })
            .collect()
    };
    if explicit.is_empty() == query.is_empty() {
        return Err(reject("expected exactly one workflow batch selector"));
    }
    let mut progress = match ctx
        .heartbeat_details()
        .deserialize::<Progress>()
        .ok()
        .flatten()
    {
        Some(value) => value,
        None => Progress {
            total_estimate: if query.is_empty() {
                explicit.len() as i64
            } else {
                target_kind
                    .count(frontend.clone(), namespace, &query)
                    .await
                    .map_err(visibility_error)?
            },
            ..Default::default()
        },
    };
    let requested = f64::from(request.max_operations_per_second);
    let limiter = DynamicRateLimiter::outgoing(move || {
        if requested > 0.0 {
            max_rps.min(requested)
        } else {
            max_rps
        }
    });
    let concurrency = usize::try_from(input.concurrency)
        .ok()
        .filter(|v| *v > 0)
        .unwrap_or(default_concurrency.max(1));
    let mut explicit = Some(explicit);
    let interval = ctx
        .info()
        .heartbeat_timeout
        .unwrap_or(Duration::from_secs(10))
        / 4;
    let mut heartbeat = tokio::time::interval(interval.max(Duration::from_millis(1)));
    heartbeat.tick().await;
    loop {
        let (targets, next_token) = if query.is_empty() {
            (explicit.take().unwrap_or_default(), None)
        } else {
            let page = target_kind.list(
                frontend.clone(),
                namespace,
                &query,
                page_size,
                STANDARD.decode(progress.page_token.as_deref().unwrap_or_default())?,
            );
            tokio::pin!(page);
            let response = loop {
                tokio::select! {
                    () = ctx.cancelled() => return Err(ActivityError::cancelled()),
                    _ = heartbeat.tick() => ctx.record_heartbeat(progress.clone()).await?,
                    response = &mut page => break response.map_err(visibility_error)?,
                }
            };
            let token = (!response.1.is_empty()).then(|| STANDARD.encode(response.1));
            (response.0, token)
        };
        if targets.is_empty() && next_token.is_none() {
            return Ok(progress);
        }
        let mut pending = stream::iter(targets)
            .map(|execution| {
                let client = frontend.clone();
                let limiter = &limiter;
                let terminal = &input.non_retryable_errors;
                let attempts = input.attempts_on_retryable_error;
                let request = &request;
                async move {
                    for _ in 0..=attempts.max(0) {
                        let send = async {
                            limiter.wait_n(1, None).await.map_err(|_| {
                                tonic::Status::resource_exhausted("batch rate limit")
                            })?;
                            apply(&client, request, &execution).await
                        };
                        match tokio::time::timeout(Duration::from_secs(30), send).await {
                            Ok(Ok(_)) => return true,
                            Ok(Err(err)) if err.code() == Code::NotFound => return true,
                            Ok(Err(err))
                                if err.code() == Code::FailedPrecondition
                                    && target_kind != targets::Kind::Workflow
                                    && running_only =>
                            {
                                return false;
                            }
                            Ok(Err(err))
                                if matches!(
                                    request.operation.as_ref(),
                                    Some(Operation::UpdateWorkflowOptionsOperation(_))
                                ) && err.message().contains("is not present in task queue") =>
                            {
                                return false;
                            }
                            Ok(Err(err))
                                if err.code() == Code::InvalidArgument
                                    || terminal.iter().any(|s| s == err.message()) =>
                            {
                                return false;
                            }
                            _ => {}
                        }
                    }
                    false
                }
            })
            .buffer_unordered(concurrency);
        // A heartbeat advances only once the entire page is complete. Retrying an
        // interrupted page is safe because termination treats NotFound as success.
        let checkpoint = progress.clone();
        loop {
            tokio::select! {
                biased;
                () = ctx.cancelled() => return Err(ActivityError::cancelled()),
                _ = heartbeat.tick() => ctx.record_heartbeat(checkpoint.clone()).await?,
                result = pending.next() => match result {
                    Some(true) => progress.success_count += 1,
                    Some(false) => progress.error_count += 1,
                    None => break,
                },
            }
        }
        progress.current_page += 1;
        progress.page_token = next_token;
        if progress.page_token.is_none() {
            return Ok(progress);
        }
    }
}
