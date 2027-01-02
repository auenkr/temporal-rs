//! The activities, which only call history and the admin service.

use std::{collections::BTreeMap, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::Utc;
use temporal_common::{
    error::ServiceError,
    go::strconv,
    payload::{ENCODING, encoding},
};
use temporal_proto::temporal::{
    api::common::v1::{Payload, Payloads},
    server::api::{
        adminservice::v1::{AddTasksRequest, add_tasks_request::Task},
        common::v1::{HistoryDlqKey, HistoryDlqTaskMetadata, HistoryTask},
        historyservice::v1::{DeleteDlqTasksRequest, GetDlqTasksRequest},
    },
};
use temporal_workflow::{ActivityContext, Error, Registry, value};
use tonic::{Code, Request, Response, Status};

use super::{
    ACTIVITY_NAMES, DELETE_TASKS, DeleteParams, Dlq, INVALID_REQUEST, Key, MergeParams,
    RE_ENQUEUE_TASKS, READ_TASKS, json::HistoryTaskJson,
};
use crate::service_error;

type Outcome = Result<Option<Payloads>, Error>;

pub(super) fn register(registry: &mut Registry, dlq: Arc<Dlq>, key: Option<Key>) {
    for name in ACTIVITY_NAMES {
        let dlq = dlq.clone();
        let key = key.clone();
        registry.activity(name, move |context, input| {
            let dlq = dlq.clone();
            let key = key.clone();
            async move {
                let input = input.as_ref();
                if let Some(expected) = key {
                    let actual: Key = value::from_json(argument(input, 0)).map_err(undecodable)?;
                    if actual != expected {
                        return Err(Error::application(
                            "DLQ key outside registered scope",
                            INVALID_REQUEST,
                            true,
                        ));
                    }
                }
                match name {
                    DELETE_TASKS => dlq.delete(&context, input).await,
                    READ_TASKS => dlq.read(&context, input).await,
                    RE_ENQUEUE_TASKS => dlq.re_enqueue(&context, input).await,
                    _ => unreachable!("unhandled DLQ activity"),
                }
            }
        });
    }
}

// Go's converter decodes []byte according to the payload encoding. In
// particular a JSON base64 string is not itself the opaque cursor.
fn page_token(token: Option<&Payload>) -> Result<Bytes, Error> {
    let Some(token) = token else {
        return Ok(Bytes::new());
    };
    match token.metadata.get(ENCODING).map(|v| &v[..]) {
        Some(kind) if kind == encoding::NIL.as_bytes() => Ok(Bytes::new()),
        Some(kind) if kind == encoding::BINARY.as_bytes() => Ok(token.data.clone()),
        Some(kind) if kind == encoding::JSON.as_bytes() => {
            #[derive(serde::Deserialize)]
            #[serde(untagged)]
            enum Cursor {
                Base64(String),
                Bytes(Vec<u8>),
            }
            match value::from_json::<Option<Cursor>>(Some(token)).map_err(undecodable)? {
                None => Ok(Bytes::new()),
                Some(Cursor::Bytes(data)) => Ok(data.into()),
                Some(Cursor::Base64(text)) => STANDARD
                    .decode(text.replace(['\r', '\n'], ""))
                    .map(Bytes::from)
                    .map_err(undecodable),
            }
        }
        _ => Err(undecodable("unsupported DLQ page token encoding")),
    }
}

fn undecodable(error: impl std::fmt::Display) -> Error {
    let message =
        format!("unable to decode the activity function input payload with error: {error}");
    Error::application(message, "", false)
}

fn argument(input: Option<&Payloads>, index: usize) -> Option<&Payload> {
    input?.payloads.get(index)
}

fn proto_key(key: Key) -> HistoryDlqKey {
    HistoryDlqKey {
        task_category: key.task_category_id as i32,
        source_cluster: key.source_cluster,
        target_cluster: key.target_cluster,
    }
}

/// `convertServerErr`: what is wrong with a request stays wrong. Everything else may pass.
fn convert(status: Status, message: impl Into<String>) -> Error {
    let error = ServiceError::from(status);
    let cause = service_error(&error);
    if matches!(error.code(), Code::InvalidArgument | Code::NotFound) {
        return Error::application(message, INVALID_REQUEST, true).with_cause(cause);
    }
    cause
}

/// A request that the server gives up on together with the attempt.
fn request<T>(context: &ActivityContext, message: T) -> Request<T> {
    let mut request = Request::new(message);
    let left = context.info.deadline.signed_duration_since(Utc::now());
    request.set_timeout(left.to_std().unwrap_or_default());
    request
}

/// Waits for an answer until the attempt ends.
async fn answer<R>(
    context: &ActivityContext,
    failed: impl Into<String>,
    call: impl Future<Output = Result<Response<R>, Status>>,
) -> Result<R, Error> {
    tokio::select! {
        () = context.cancel.cancelled() => Err(Error::canceled(None)),
        response = call => match response {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => Err(convert(status, failed)),
        },
    }
}

impl Dlq {
    pub(super) async fn delete(
        &self,
        context: &ActivityContext,
        input: Option<&Payloads>,
    ) -> Outcome {
        let params: DeleteParams = value::from_json(argument(input, 0)).map_err(undecodable)?;
        let message = DeleteDlqTasksRequest {
            dlq_key: Some(proto_key(params.key)),
            inclusive_max_task_metadata: Some(HistoryDlqTaskMetadata {
                message_id: params.max_message_id,
            }),
        };
        let call = self.history.delete_dlq_tasks(request(context, message));
        let response = answer(context, "DeleteDLQTasks failed", call).await?;
        Ok(Some(value::single(value::message(&response))))
    }

    pub(super) async fn read(
        &self,
        context: &ActivityContext,
        input: Option<&Payloads>,
    ) -> Outcome {
        let params: MergeParams = value::from_json(argument(input, 0)).map_err(undecodable)?;
        let message = GetDlqTasksRequest {
            dlq_key: Some(proto_key(params.key)),
            page_size: params.batch_size as i32,
            next_page_token: page_token(argument(input, 1))?,
        };
        let call = self.history.get_dlq_tasks(request(context, message));
        let response = answer(context, "GetDLQTasks failed", call).await?;
        Ok(Some(value::single(value::message(&response))))
    }

    /// Makes a request for each shard, because the shards can be on different hosts.
    pub(super) async fn re_enqueue(
        &self,
        context: &ActivityContext,
        input: Option<&Payloads>,
    ) -> Outcome {
        let params: MergeParams = value::from_json(argument(input, 0)).map_err(undecodable)?;
        let tasks: Vec<HistoryTaskJson> =
            value::from_json(argument(input, 1)).map_err(undecodable)?;
        let mut shards = BTreeMap::<i32, Vec<Task>>::new();
        for task in tasks {
            let task = HistoryTask::try_from(task).map_err(undecodable)?;
            shards.entry(task.shard_id).or_default().push(Task {
                category_id: params.key.task_category_id as i32,
                blob: task.blob,
            });
        }
        let cluster = &params.key.source_cluster;
        let admin = (self.admin)(cluster).map_err(|error| {
            let message = format!(
                "unable to dial admin service for cluster {}: {error}",
                strconv::quote(cluster)
            );
            // The type that `fmt.Errorf` makes.
            Error::application(message, "wrapError", false).with_cause(service_error(&error))
        })?;
        for (shard_id, tasks) in shards {
            let failed = format!("AddTasks failed while re-enqueuing tasks to shard {shard_id}");
            let call = admin.add_tasks(request(context, AddTasksRequest { shard_id, tasks }));
            answer(context, failed, call).await?;
        }
        Ok(None)
    }
}
