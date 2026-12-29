//! Batch operations (`service/worker/batcher`): a workflow with one activity, which applies an
//! operation to each execution that a query finds or a list names.

mod activity;
mod admin;
pub(crate) use admin::{archetype_id, workflow_archetype_id};
mod operations;
mod pages;
mod reset;
mod targets;

use std::sync::Arc;

use base64::Engine;
use base64::engine::{GeneralPurpose, GeneralPurposeConfig};
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use temporal_common::{
    go::Duration,
    metrics::Handler,
    quotas::RateLimiter,
    timestamp::{from_proto_duration, to_proto_duration},
};
use temporal_dynamicconfig::Collection;
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payloads, RetryPolicy},
        workflowservice::v1::workflow_service_server::WorkflowService,
    },
    server::api::{
        adminservice::v1::admin_service_server::AdminService, batch::v1::BatchOperationInput,
        historyservice::v1::history_service_server::HistoryService,
    },
};
use temporal_workflow::{
    ActivityOptions, Context, Error, Exit, Registry, WorkflowResult,
    value::{self, DecodeError},
};

/// Both names have the same input. The frontend starts the first one.
pub const WORKFLOW_TYPES: [&str; 2] = [
    "temporal-sys-batch-workflow",
    "temporal-sys-batch-workflow-protobuf",
];
const ACTIVITY: &str = "BatchActivityWithProtobuf";
const STATS_MEMO: &str = "batch_operation_stats";

const DEFAULT_ATTEMPTS: i64 = 50;
const DEFAULT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// The executions that one request to the visibility store returns.
pub const PAGE_SIZE: i32 = 1000;

/// How far a batch is (`HeartBeatDetails`): the result of the activity and of the workflow, and what
/// the next attempt goes on from.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct Progress {
    /// Of the first page that is not complete.
    #[serde(
        alias = "pageToken",
        serialize_with = "write_bytes",
        deserialize_with = "read_bytes"
    )]
    pub page_token: Bytes,
    #[serde(alias = "currentPage")]
    pub current_page: i64,
    #[serde(alias = "totalEstimate")]
    pub total_estimate: i64,
    #[serde(alias = "successCount")]
    pub success_count: i64,
    #[serde(alias = "errorCount")]
    pub error_count: i64,
}

// Go's encoding/json uses base64.StdEncoding for []byte. Padding is required,
// but the unused low bits of the last sextet are ignored on decode.
const PAGE_TOKEN_ENCODING: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

fn write_bytes<S: Serializer>(bytes: &Bytes, serializer: S) -> Result<S::Ok, S::Error> {
    let encoded = (!bytes.is_empty()).then(|| PAGE_TOKEN_ENCODING.encode(bytes));
    encoded.serialize(serializer)
}

fn read_bytes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Bytes, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Token {
        Encoded(String),
        Array(Vec<u8>),
    }

    match Option::<Token>::deserialize(deserializer)? {
        None => Ok(Bytes::new()),
        Some(Token::Array(bytes)) => Ok(bytes.into()),
        Some(Token::Encoded(mut encoded)) => {
            encoded.retain(|ch| ch != '\r' && ch != '\n');
            PAGE_TOKEN_ENCODING
                .decode(encoded)
                .map(Bytes::from)
                .map_err(de::Error::custom)
        }
    }
}

/// `BatchOperationStats`
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Stats {
    num_success: i64,
    num_failure: i64,
}

/// What the batches of a namespace need.
pub struct Batcher {
    pub namespace: String,
    pub namespace_id: String,
    pub config: Arc<Collection>,
    pub metrics: Handler,
    pub frontend: Arc<dyn WorkflowService>,
    pub admin: Arc<dyn AdminService>,
    pub history: Arc<dyn HistoryService>,
    /// Of this host, for all admin batches.
    pub admin_limiter: Arc<dyn RateLimiter>,
    /// [`PAGE_SIZE`], except in tests.
    pub page_size: i32,
}

pub fn register(registry: &mut Registry, batcher: Arc<Batcher>) {
    for name in WORKFLOW_TYPES {
        registry.workflow(name, run);
    }
    registry.activity(ACTIVITY, move |context, input| {
        let batcher = batcher.clone();
        async move {
            let input = value::to_message(value::first(input.as_ref()))
                .map_err(|error| Error::application(error.to_string(), "", false))?;
            batcher.run(context, input).await
        }
    });
}

fn with_defaults(mut input: BatchOperationInput) -> BatchOperationInput {
    if input.attempts_on_retryable_error < 1 {
        input.attempts_on_retryable_error = DEFAULT_ATTEMPTS;
    }
    if from_proto_duration(input.activity_heartbeat_timeout.as_ref()) <= Duration::ZERO {
        input.activity_heartbeat_timeout = Some(to_proto_duration(DEFAULT_HEARTBEAT_TIMEOUT));
    }
    input
}

/// `BatchWorkflowProtobuf`
async fn run(context: Context, input: Option<Payloads>) -> WorkflowResult {
    let undecodable = |error: DecodeError| {
        let message =
            format!("unable to decode the workflow function input payload with error: {error}");
        Exit::Failed(Error::application(message, "", false))
    };
    let input = value::first(input.as_ref());
    if input.is_none_or(temporal_common::payload::is_nil) {
        return Err(Error::application("batchParams is nil", "", false).into());
    }
    let input = with_defaults(value::to_message(input).map_err(undecodable)?);
    let options = ActivityOptions {
        schedule_to_start: Duration::from_secs(5 * 60),
        start_to_close: Duration::from_secs(20 * 365 * 24 * 60 * 60),
        heartbeat: from_proto_duration(input.activity_heartbeat_timeout.as_ref()),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::from_secs(10))),
            backoff_coefficient: 1.7,
            maximum_interval: Some(to_proto_duration(Duration::from_secs(5 * 60))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = context
        .execute_activity(options, ACTIVITY, [value::message(&input)])
        .get()
        .await?;
    let progress: Progress = value::from_json(value::first(result.as_ref()))
        .map_err(|error| Error::application(error.to_string(), "", false))?;
    let stats = value::json(&Stats {
        num_success: progress.success_count,
        num_failure: progress.error_count,
    });
    context.upsert_memo(Memo {
        fields: [(STATS_MEMO.to_owned(), stats)].into(),
    });
    Ok(Some(value::single(value::json(&progress))))
}

#[cfg(test)]
mod tests;
