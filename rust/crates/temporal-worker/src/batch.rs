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
        workflow_commands::{CompleteWorkflowExecution, FailWorkflowExecution, ModifyWorkflowProperties, ScheduleActivity, workflow_command::Variant as Command},
    },
    temporal::api::common::v1::{Memo, Payload, RetryPolicy},
};

pub const NAMES: [&str; 2] = ["temporal-sys-batch-workflow", "temporal-sys-batch-workflow-protobuf"];

#[derive(Default, Serialize, Deserialize)]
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
    let [mut payload]: [Payload; 1] = start.arguments.try_into().map_err(|_| anyhow::anyhow!("expected one batch input"))?;
    ensure!(payload.metadata.get(ENCODING).is_some_and(|v| v.as_slice() == encoding::PROTO.as_bytes()), "expected binary batch protobuf");
    let mut input = BatchOperationInput::decode(payload.data.as_slice())?;
    if input.attempts_on_retryable_error < 1 {
        input.attempts_on_retryable_error = 50;
    }
    let timeout = input.activity_heartbeat_timeout.as_ref().map_or(0, |d| i128::from(d.seconds)*1_000_000_000 + i128::from(d.nanos));
    let heartbeat = if timeout <= 0 {
        input.activity_heartbeat_timeout = Some(Default::default());
        input.activity_heartbeat_timeout.as_mut().unwrap().seconds = 10;
        Duration::from_secs(10)
    } else {
        Duration::from_nanos(timeout.min(i128::from(i64::MAX)) as u64)
    };
    payload.metadata.insert(MESSAGE_TYPE.to_owned(), BatchOperationInput::full_name().into_bytes());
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
    match activity.result.and_then(|v| v.status).context("missing batch result")? {
        Status::Completed(success) => {
            let result = success.result.context("missing heartbeat details")?;
            let progress: Progress = serde_json::from_slice(&result.data)?;
            let stats = Payload {
                metadata: [(ENCODING.to_owned(), encoding::JSON.as_bytes().to_vec())].into(),
                data: serde_json::to_vec(&Stats {num_success: progress.success_count, num_failure: progress.error_count})?,
                ..Default::default()
            };
            Ok(vec![
                Command::ModifyWorkflowProperties(ModifyWorkflowProperties {
                    upserted_memo: Some(Memo {fields: [("batch_operation_stats".to_owned(), stats)].into()}),
                }),
                Command::CompleteWorkflowExecution(CompleteWorkflowExecution {result: Some(result)}),
            ])
        }
        Status::Cancelled(_) => Ok(vec![Command::CancelWorkflowExecution(Default::default())]),
        Status::Failed(error) => Ok(vec![Command::FailWorkflowExecution(FailWorkflowExecution {failure: error.failure})]),
        Status::Backoff(_) => bail!("unexpected local batch activity backoff"),
    }
}
