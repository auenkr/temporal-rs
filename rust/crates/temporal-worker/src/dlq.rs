//! Purges and merges the dead letter queues of the history service (`service/worker/dlq`). One
//! workflow does both, so that nothing deletes tasks while others enqueue them again.

mod activities;
mod json;

use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use temporal_common::{
    error::ServiceError,
    go::Duration,
    headers::{CallerInfo, caller_type},
    payload,
    primitives::DLQ_ACTIVITY_TASK_QUEUE,
    timestamp::to_proto_duration,
};
use temporal_proto::temporal::{
    api::common::v1::{Payloads, RetryPolicy},
    server::api::{
        adminservice::v1::{GetDlqTasksResponse, admin_service_server::AdminService},
        historyservice::v1::{DeleteDlqTasksResponse, history_service_server::HistoryService},
    },
};
use temporal_workflow::{
    ActivityOptions, Context, Error, Exit, Registry, WorkflowResult,
    value::{self, DecodeError},
};

use json::HistoryTaskJson;

/// The admin handler of the frontend starts it.
pub const WORKFLOW_TYPE: &str = "temporal-sys-dlq-workflow";
/// Deletes everything up to a message.
pub const TYPE_DELETE: &str = "delete";
/// Enqueues everything up to a message again, and deletes it, batch by batch.
pub const TYPE_MERGE: &str = "merge";
pub const PROGRESS_QUERY: &str = "dlq-job-progress-query";
pub const MAX_MERGE_BATCH_SIZE: i64 = 1000;
pub const DEFAULT_MERGE_BATCH_SIZE: i64 = 100;

const DELETE_TASKS: &str = "dlq-delete-tasks-activity";
const READ_TASKS: &str = "dlq-read-tasks-activity";
const RE_ENQUEUE_TASKS: &str = "dlq-re-enqueue-tasks-activity";
pub(crate) const ACTIVITY_NAMES: [&str; 3] = [DELETE_TASKS, READ_TASKS, RE_ENQUEUE_TASKS];

const INVALID_WORKFLOW_TYPE: &str = "dlq-error-type-invalid-workflow-type";
const INVALID_REQUEST: &str = "dlq-error-type-invalid-request";

/// All tasks go at once when a queue is purged.
const DELETE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// Of the activities that work on one batch.
const MERGE_TIMEOUT: Duration = Duration::from_secs(15);

const FIRST_MESSAGE_ID: i64 = 0;

/// Names a queue.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Key {
    #[serde(rename = "TaskCategoryID")]
    pub task_category_id: i64,
    /// Where replication tasks come from. The target cluster for all other tasks.
    #[serde(rename = "SourceCluster")]
    pub source_cluster: String,
    /// The cluster with the queue.
    #[serde(rename = "TargetCluster")]
    pub target_cluster: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeleteParams {
    #[serde(flatten)]
    pub key: Key,
    /// The last message that goes.
    #[serde(rename = "MaxMessageID")]
    pub max_message_id: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MergeParams {
    #[serde(flatten)]
    pub key: Key,
    /// The last message that goes.
    #[serde(rename = "MaxMessageID")]
    pub max_message_id: i64,
    /// Zero for [`DEFAULT_MERGE_BATCH_SIZE`].
    #[serde(rename = "BatchSize")]
    pub batch_size: i64,
}

/// The argument of the workflow.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct WorkflowParams {
    /// [`TYPE_DELETE`] or [`TYPE_MERGE`].
    pub workflow_type: String,
    pub delete_params: DeleteParams,
    pub merge_params: MergeParams,
}

/// The answer to [`PROGRESS_QUERY`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Progress {
    #[serde(rename = "MaxMessageIDToProcess")]
    pub max_message_id_to_process: i64,
    #[serde(rename = "LastProcessedMessageID")]
    pub last_processed_message_id: i64,
    #[serde(rename = "NumberOfMessagesProcessed")]
    pub number_of_messages_processed: i64,
    #[serde(rename = "WorkflowType")]
    pub workflow_type: String,
    #[serde(rename = "DlqKey")]
    pub dlq_key: Key,
}

/// Finds the admin service of a cluster by its name.
pub type Dial = Arc<dyn Fn(&str) -> Result<Arc<dyn AdminService>, ServiceError> + Send + Sync>;

/// What the activities need.
pub struct Dlq {
    pub history: Arc<dyn HistoryService>,
    pub admin: Dial,
}

/// Bind one queue to the History service of its holder and the Admin
/// dialer of its source. The owner supplies trusted cluster bindings.
/// Only the selected dialer is retained and it runs once per enqueue
/// attempt, so a transient dial failure can be retried by the activity.
pub fn register_routed(
    default: &mut Registry,
    key: Key,
    local_cluster: &str,
    history: Arc<dyn HistoryService>,
    admins: &std::collections::BTreeMap<String, Dial>,
) -> Result<(&'static str, Registry), &'static str> {
    if key.target_cluster != local_cluster {
        return Err("DLQ target must match the local History cluster");
    }
    let source = key.source_cluster.clone();
    let dial = admins
        .get(&source)
        .ok_or("no Admin route for DLQ source")?
        .clone();
    let admin: Dial = Arc::new(move |cluster| {
        if cluster != source {
            return Err(ServiceError::not_found("Admin outside DLQ scope"));
        }
        dial(cluster)
    });
    register_scoped(default, Arc::new(Dlq { history, admin }), key)
}

/// For the default queue of the system worker.
pub fn register_workflow(registry: &mut Registry) {
    registry.workflow(WORKFLOW_TYPE, run);
}

/// For [`DLQ_ACTIVITY_TASK_QUEUE`] with [`activity_caller`], and for the default queue, where Go
/// registers them as well.
pub fn register_activities(registry: &mut Registry, dlq: Arc<Dlq>) {
    activities::register(registry, dlq, None);
}

/// Attach the workflow and compatibility activities to the caller's default
/// registry and return the dedicated activity registry. The caller owns the
/// default queue's background priority and both workers' lifetimes. This
/// registration never starts polling or resolves any service addresses.
pub fn register_scoped(
    default: &mut Registry,
    dlq: Arc<Dlq>,
    key: Key,
) -> Result<(&'static str, Registry), &'static str> {
    if !(1..=i64::from(i32::MAX)).contains(&key.task_category_id)
        || key.source_cluster.trim().is_empty()
        || key.target_cluster.trim().is_empty()
    {
        return Err("a scoped DLQ requires a category, source and target");
    }
    if default
        .workflow_names()
        .chain(default.activity_names())
        .any(|name| name == WORKFLOW_TYPE || ACTIVITY_NAMES.contains(&name))
    {
        return Err("DLQ registration already present");
    }
    let mut dedicated = Registry::new();
    register_workflow(default);
    activities::register(default, dlq.clone(), Some(key.clone()));
    activities::register(&mut dedicated, dlq, Some(key));
    dedicated.run_activities_as(activity_caller());
    Ok((DLQ_ACTIVITY_TASK_QUEUE, dedicated))
}

/// Who the requests of the worker on [`DLQ_ACTIVITY_TASK_QUEUE`] come from.
pub fn activity_caller() -> CallerInfo {
    CallerInfo::new("", caller_type::PREEMPTABLE, "")
}

fn retry_policy(backoff_coefficient: f64) -> RetryPolicy {
    RetryPolicy {
        initial_interval: Some(to_proto_duration(Duration::from_millis(100))),
        backoff_coefficient,
        maximum_interval: Some(to_proto_duration(Duration::ZERO)),
        maximum_attempts: 10,
        ..Default::default()
    }
}

/// The waits grow fast, because a purge can be expensive.
fn delete_options() -> ActivityOptions {
    ActivityOptions {
        task_queue: DLQ_ACTIVITY_TASK_QUEUE.to_owned(),
        start_to_close: DELETE_TIMEOUT,
        retry_policy: Some(retry_policy(2.0)),
        ..Default::default()
    }
}

fn merge_options() -> ActivityOptions {
    ActivityOptions {
        task_queue: DLQ_ACTIVITY_TASK_QUEUE.to_owned(),
        start_to_close: MERGE_TIMEOUT,
        retry_policy: Some(retry_policy(1.2)),
        ..Default::default()
    }
}

fn undecodable(error: DecodeError) -> Error {
    Error::application(error.to_string(), "", false)
}

/// The progress that queries see. The lock is never held while the workflow waits.
#[derive(Clone)]
struct Shared(Arc<Mutex<Progress>>);

impl Shared {
    fn with<T>(&self, f: impl FnOnce(&mut Progress) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

async fn run(context: Context, input: Option<Payloads>) -> WorkflowResult {
    let params: WorkflowParams =
        value::from_json(value::first(input.as_ref())).map_err(|error| {
            let message =
                format!("unable to decode the workflow function input payload with error: {error}");
            Exit::Failed(Error::application(message, "", false))
        })?;
    let progress = Shared(Arc::new(Mutex::new(Progress {
        workflow_type: params.workflow_type.clone(),
        ..Default::default()
    })));
    let answer = progress.clone();
    context.set_query_handler(PROGRESS_QUERY, move |_| {
        Ok(value::single(answer.with(|progress| value::json(progress))))
    });
    match params.workflow_type.as_str() {
        TYPE_DELETE => {
            let params = params.delete_params;
            progress.with(|progress| {
                progress.max_message_id_to_process = params.max_message_id;
                progress.dlq_key = params.key.clone();
            });
            let result = context
                .execute_activity(delete_options(), DELETE_TASKS, [value::json(&params)])
                .get()
                .await?;
            let response: DeleteDlqTasksResponse =
                value::to_message(value::first(result.as_ref())).map_err(undecodable)?;
            progress.with(|progress| {
                progress.last_processed_message_id = params.max_message_id;
                progress.number_of_messages_processed = response.messages_deleted;
            });
            Ok(None)
        }
        TYPE_MERGE => {
            let params = params.merge_params;
            progress.with(|progress| {
                progress.max_message_id_to_process = params.max_message_id;
                progress.dlq_key = params.key.clone();
            });
            merge(&context, params, &progress).await?;
            Ok(None)
        }
        other => Err(Error::application(other, INVALID_WORKFLOW_TYPE, true).into()),
    }
}

/// `parseMergeParams`
fn with_batch_size(mut params: MergeParams) -> Result<MergeParams, Error> {
    let size = params.batch_size;
    let invalid = |message: String, cause| {
        Error::application(message, INVALID_REQUEST, true)
            .with_cause(Error::application(cause, "", false))
    };
    if size < 0 {
        return Err(invalid(
            format!("Invalid batch size of {size}"),
            "BatchSize must be positive or 0 to use the default",
        ));
    }
    if size > MAX_MERGE_BATCH_SIZE {
        return Err(invalid(
            format!("Batch size, {size}, must be less than or equal to {MAX_MERGE_BATCH_SIZE}"),
            "BatchSize too large",
        ));
    }
    if size == 0 {
        params.batch_size = DEFAULT_MERGE_BATCH_SIZE;
    }
    Ok(params)
}

async fn merge(context: &Context, params: MergeParams, progress: &Shared) -> Result<(), Error> {
    let params = with_batch_size(params)?;
    let mut next_page_token = Vec::new();
    loop {
        let input = [value::json(&params), payload::from_bytes(next_page_token)];
        let result = context
            .execute_activity(merge_options(), READ_TASKS, input)
            .get()
            .await?;
        // The activity returns the response of history, which is the same on the wire.
        let page: GetDlqTasksResponse =
            value::to_message(value::first(result.as_ref())).map_err(undecodable)?;
        if page.dlq_tasks.is_empty() {
            return Ok(());
        }
        next_page_token = page.next_page_token.to_vec();

        let mut tasks = Vec::with_capacity(page.dlq_tasks.len());
        let mut last = FIRST_MESSAGE_ID;
        for task in page.dlq_tasks {
            let id = task.metadata.unwrap_or_default().message_id;
            if id <= params.max_message_id {
                tasks.push(HistoryTaskJson::from(task.payload.unwrap_or_default()));
                last = last.max(id);
            }
        }

        let input = [value::json(&params), value::json(&tasks)];
        context
            .execute_activity(merge_options(), RE_ENQUEUE_TASKS, input)
            .get()
            .await?;

        let delete = DeleteParams {
            key: params.key.clone(),
            max_message_id: last,
        };
        context
            .execute_activity(delete_options(), DELETE_TASKS, [value::json(&delete)])
            .get()
            .await?;
        progress.with(|progress| {
            progress.last_processed_message_id = last;
            progress.number_of_messages_processed += tasks.len() as i64;
        });
        if next_page_token.is_empty() || last == params.max_message_id {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests;
