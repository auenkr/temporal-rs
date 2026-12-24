//! Both persisted batch workflow names dispatch to Go's BatchWorkflowProtobuf.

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

use futures::{StreamExt, stream};
use temporal_common::quotas::{DynamicRateLimiter, RateLimiter};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    workflowservice::v1::{
        TerminateWorkflowExecutionRequest, start_batch_operation_request::Operation,
        workflow_service_client::WorkflowServiceClient,
    },
};
use temporalio_common::error::ApplicationFailure;
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use tonic::{Code, transport::Channel};

fn reject(message: &'static str) -> ActivityError {
    ActivityError::application(ApplicationFailure::non_retryable(message))
}

#[allow(deprecated)]
pub async fn execute(
    ctx: ActivityContext,
    input: BatchOperationInput,
    namespace: &str,
    namespace_id: &str,
    frontend: &WorkflowServiceClient<Channel>,
    max_rps: f64,
    default_concurrency: usize,
) -> Result<Progress, ActivityError> {
    if input.admin_request.is_some() {
        return Err(reject("admin batches require the system namespace worker"));
    }
    let request = input
        .request
        .ok_or_else(|| reject("missing batch request"))?;
    if input.namespace_id != namespace_id || request.namespace != namespace {
        return Err(reject("namespace mismatch"));
    }
    if !request.visibility_query.is_empty() {
        return Err(reject("expected explicit workflow targets"));
    }
    let Some(Operation::TerminationOperation(operation)) = request.operation else {
        return Err(reject("unsupported workflow batch operation"));
    };
    let targets = if request.target_executions.is_empty() {
        request.executions
    } else {
        request
            .target_executions
            .into_iter()
            .map(|target| WorkflowExecution {
                workflow_id: target.business_id,
                run_id: target.run_id,
            })
            .collect()
    };
    let mut progress = ctx
        .heartbeat_details()
        .deserialize::<Progress>()
        .ok()
        .flatten()
        .unwrap_or_else(|| Progress {
            total_estimate: targets.len() as i64,
            ..Default::default()
        });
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
    let template = TerminateWorkflowExecutionRequest {
        namespace: namespace.to_owned(),
        reason: request.reason,
        identity: operation.identity,
        details: operation.details,
        ..Default::default()
    };
    let mut pending = stream::iter(targets)
        .map(|execution| {
            let mut client = frontend.clone();
            let limiter = &limiter;
            let terminal = &input.non_retryable_errors;
            let attempts = input.attempts_on_retryable_error;
            let request = TerminateWorkflowExecutionRequest {
                workflow_execution: Some(execution),
                ..template.clone()
            };
            async move {
                for _ in 0..=attempts.max(0) {
                    let send = async {
                        limiter
                            .wait_n(1, None)
                            .await
                            .map_err(|_| tonic::Status::resource_exhausted("batch rate limit"))?;
                        client.terminate_workflow_execution(request.clone()).await
                    };
                    match tokio::time::timeout(Duration::from_secs(30), send).await {
                        Ok(Ok(_)) => return true,
                        Ok(Err(err)) if err.code() == Code::NotFound => return true,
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
    let interval = ctx
        .info()
        .heartbeat_timeout
        .unwrap_or(Duration::from_secs(10))
        / 4;
    let mut heartbeat = tokio::time::interval(interval.max(Duration::from_millis(1)));
    heartbeat.tick().await;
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
    progress.page_token = None;
    Ok(progress)
}
