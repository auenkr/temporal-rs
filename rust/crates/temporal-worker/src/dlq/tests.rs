//! The activities against services in this process, and the values as Go writes them.

use std::collections::VecDeque;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::Utc;
use temporal_proto::temporal::{
    api::common::v1::DataBlob,
    server::api::{
        adminservice::v1::{AddTasksRequest, AddTasksResponse},
        common::v1::{HistoryDlqTask, HistoryDlqTaskMetadata, HistoryTask},
        historyservice::v1::{
            DeleteDlqTasksRequest, GetDlqTasksRequest, GetDlqTasksResponse as HistoryPage,
        },
    },
};
use temporal_workflow::{ActivityContext, ActivityInfo};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use super::*;

#[derive(Default)]
struct Services {
    /// Of the next calls.
    errors: Mutex<VecDeque<Status>>,
    reads: Mutex<Vec<GetDlqTasksRequest>>,
    deletes: Mutex<Vec<DeleteDlqTasksRequest>>,
    adds: Mutex<Vec<AddTasksRequest>>,
    hangs: bool,
}

impl Services {
    async fn result<T>(&self, request: &Request<T>) -> Result<(), Status> {
        assert!(request.metadata().contains_key("grpc-timeout"));
        if self.hangs {
            std::future::pending::<()>().await;
        }
        let error = self.errors.lock().unwrap().pop_front();
        error.map_or(Ok(()), Err)
    }
}

#[tonic::async_trait]
impl HistoryService for Services {
    async fn get_dlq_tasks(
        &self,
        request: Request<GetDlqTasksRequest>,
    ) -> Result<Response<HistoryPage>, Status> {
        self.result(&request).await?;
        self.reads.lock().unwrap().push(request.into_inner());
        Ok(Response::new(HistoryPage {
            dlq_tasks: vec![HistoryDlqTask {
                metadata: Some(HistoryDlqTaskMetadata { message_id: 7 }),
                payload: Some(task(3, b"x")),
            }],
            next_page_token: b"next"[..].into(),
        }))
    }

    async fn delete_dlq_tasks(
        &self,
        request: Request<DeleteDlqTasksRequest>,
    ) -> Result<Response<DeleteDlqTasksResponse>, Status> {
        self.result(&request).await?;
        self.deletes.lock().unwrap().push(request.into_inner());
        Ok(Response::new(DeleteDlqTasksResponse {
            messages_deleted: 4,
        }))
    }
}

#[tonic::async_trait]
impl AdminService for Services {
    async fn add_tasks(
        &self,
        request: Request<AddTasksRequest>,
    ) -> Result<Response<AddTasksResponse>, Status> {
        self.result(&request).await?;
        self.adds.lock().unwrap().push(request.into_inner());
        Ok(Response::new(AddTasksResponse::default()))
    }
}

fn task(shard_id: i32, data: &'static [u8]) -> HistoryTask {
    HistoryTask {
        shard_id,
        blob: Some(DataBlob {
            encoding_type: 1,
            data: data.into(),
        }),
    }
}

fn key() -> Key {
    Key {
        task_category_id: 2,
        source_cluster: "from".to_owned(),
        target_cluster: "to".to_owned(),
    }
}

fn merge_params() -> MergeParams {
    MergeParams {
        key: key(),
        max_message_id: 9,
        batch_size: 5,
    }
}

fn context() -> ActivityContext {
    let now = Utc::now();
    ActivityContext {
        info: ActivityInfo {
            activity_id: "5".to_owned(),
            activity_type: String::new(),
            attempt: 1,
            namespace: "test".to_owned(),
            task_queue: DLQ_ACTIVITY_TASK_QUEUE.to_owned(),
            workflow_type: WORKFLOW_TYPE.to_owned(),
            workflow_execution: Default::default(),
            scheduled_time: now,
            started_time: now,
            deadline: now + chrono::Duration::hours(1),
            heartbeat_timeout: Duration::ZERO,
            is_local: false,
            heartbeat_details: None,
        },
        cancel: CancellationToken::new(),
        heartbeat: None,
    }
}

fn dlq(services: &Arc<Services>) -> Dlq {
    let admin = services.clone();
    Dlq {
        history: services.clone(),
        admin: Arc::new(move |cluster| {
            if cluster != "from" {
                return Err(ServiceError::not_found("no \"cluster\""));
            }
            Ok(admin.clone())
        }),
    }
}

fn failing(errors: impl IntoIterator<Item = Status>) -> Arc<Services> {
    Arc::new(Services {
        errors: Mutex::new(errors.into_iter().collect()),
        ..Default::default()
    })
}

fn json_text<T: Serialize>(value: &T) -> String {
    String::from_utf8(value::json(value).data.to_vec()).unwrap()
}

#[test]
fn parameters_are_written_as_by_go() {
    let params = WorkflowParams {
        workflow_type: TYPE_MERGE.to_owned(),
        merge_params: merge_params(),
        ..Default::default()
    };
    let text = r#"{"WorkflowType":"merge","DeleteParams":{"TaskCategoryID":0,"SourceCluster":"","TargetCluster":"","MaxMessageID":0},"MergeParams":{"TaskCategoryID":2,"SourceCluster":"from","TargetCluster":"to","MaxMessageID":9,"BatchSize":5}}"#;
    assert_eq!(json_text(&params), text);
    assert_eq!(value::from_json(Some(&value::json(&params))), Ok(params));
}

#[test]
fn progress_is_written_as_by_go() {
    let progress = Progress {
        max_message_id_to_process: 9,
        last_processed_message_id: 8,
        number_of_messages_processed: 7,
        workflow_type: TYPE_DELETE.to_owned(),
        dlq_key: key(),
    };
    let text = r#"{"MaxMessageIDToProcess":9,"LastProcessedMessageID":8,"NumberOfMessagesProcessed":7,"WorkflowType":"delete","DlqKey":{"TaskCategoryID":2,"SourceCluster":"from","TargetCluster":"to"}}"#;
    assert_eq!(json_text(&progress), text);
}

#[test]
fn tasks_are_written_as_by_go() {
    let tasks = [
        task(3, b"\xff\xfe\x00"),
        task(0, b""),
        HistoryTask::default(),
    ];
    let json: Vec<_> = tasks.iter().cloned().map(HistoryTaskJson::from).collect();
    let data = STANDARD.encode(b"\xff\xfe\x00");
    let text = format!(
        r#"[{{"shard_id":3,"blob":{{"encoding_type":1,"data":"{data}"}}}},{{"blob":{{"encoding_type":1}}}},{{}}]"#
    );
    assert_eq!(json_text(&json), text);
    let read: Vec<HistoryTaskJson> = value::from_json(Some(&value::json(&json))).unwrap();
    let read: Vec<_> = read
        .into_iter()
        .map(|task| HistoryTask::try_from(task).unwrap())
        .collect();
    assert_eq!(read, tasks);
}

#[test]
fn batch_sizes_are_checked() {
    let with = |batch_size| {
        with_batch_size(MergeParams {
            batch_size,
            ..merge_params()
        })
    };
    assert_eq!(with(0).unwrap().batch_size, DEFAULT_MERGE_BATCH_SIZE);
    assert_eq!(with(MAX_MERGE_BATCH_SIZE).unwrap().batch_size, 1000);
    assert_eq!(
        with(-1).unwrap_err().to_string(),
        "Invalid batch size of -1 (type: dlq-error-type-invalid-request, retryable: false): \
         BatchSize must be positive or 0 to use the default"
    );
    assert_eq!(
        with(1001).unwrap_err().to_string(),
        "Batch size, 1001, must be less than or equal to 1000 \
         (type: dlq-error-type-invalid-request, retryable: false): BatchSize too large"
    );
}

#[tokio::test]
async fn a_page_keeps_its_token() {
    let services = failing([]);
    let input = payload::payloads([value::json(&merge_params()), payload::from_bytes(*b"token")]);
    let result = dlq(&services).read(&context(), Some(&input)).await.unwrap();
    let page: GetDlqTasksResponse = value::to_message(value::first(result.as_ref())).unwrap();
    assert_eq!(page.next_page_token, b"next"[..]);
    assert_eq!(page.dlq_tasks[0].payload, Some(task(3, b"x")));
    let reads = services.reads.lock().unwrap();
    let key = reads[0].dlq_key.as_ref().unwrap();
    assert_eq!(
        (
            key.task_category,
            &*key.source_cluster,
            &*key.target_cluster
        ),
        (2, "from", "to")
    );
    assert_eq!(
        (reads[0].page_size, &reads[0].next_page_token[..]),
        (5, &b"token"[..])
    );
}

#[tokio::test]
async fn each_shard_gets_its_tasks_in_order() {
    let services = failing([]);
    let tasks = [task(3, b"a"), task(1, b"b"), task(3, b"c")].map(HistoryTaskJson::from);
    let input = payload::payloads([value::json(&merge_params()), value::json(&tasks)]);
    let result = dlq(&services).re_enqueue(&context(), Some(&input)).await;
    assert_eq!(result, Ok(None));
    let adds = services.adds.lock().unwrap();
    let adds: Vec<_> = adds
        .iter()
        .map(|add| {
            let blobs = add.tasks.iter().map(|task| {
                assert_eq!(task.category_id, 2);
                task.blob.as_ref().unwrap().data.to_vec()
            });
            (add.shard_id, blobs.collect::<Vec<_>>())
        })
        .collect();
    assert_eq!(
        adds,
        [
            (1, vec![b"b".to_vec()]),
            (3, vec![b"a".to_vec(), b"c".to_vec()])
        ]
    );
}

#[tokio::test]
async fn a_cluster_without_connection_may_get_one() {
    let mut params = merge_params();
    params.key.source_cluster = "else".to_owned();
    let input = payload::payloads([value::json(&params), value::json::<[i32]>(&[])]);
    let error = dlq(&failing([]))
        .re_enqueue(&context(), Some(&input))
        .await
        .unwrap_err();
    assert!(error.is_retryable(&[]));
    assert_eq!(
        error.failure().message,
        "unable to dial admin service for cluster \"else\": no \"cluster\""
    );
    assert_eq!(error.application_info().unwrap().r#type, "wrapError");
}

#[tokio::test]
async fn only_bad_requests_fail_for_good() {
    let services = failing([
        Status::invalid_argument("bad"),
        Status::not_found("gone"),
        Status::unavailable("later"),
    ]);
    let dlq = dlq(&services);
    let params = DeleteParams {
        key: key(),
        max_message_id: 9,
    };
    let input = value::single(value::json(&params));
    for (name, cause) in [("InvalidArgument", "bad"), ("NotFound", "gone")] {
        let error = dlq.delete(&context(), Some(&input)).await.unwrap_err();
        assert!(!error.is_retryable(&[]));
        let failure = error.failure();
        assert_eq!(failure.message, "DeleteDLQTasks failed");
        assert_eq!(error.application_info().unwrap().r#type, INVALID_REQUEST);
        let inner = Error::from(*failure.cause.clone().unwrap());
        assert_eq!(inner.failure().message, cause);
        assert_eq!(inner.application_info().unwrap().r#type, name);
    }
    let error = dlq.delete(&context(), Some(&input)).await.unwrap_err();
    assert!(error.is_retryable(&[]));
    assert_eq!(error.application_info().unwrap().r#type, "Unavailable");

    let result = dlq.delete(&context(), Some(&input)).await.unwrap();
    let response: DeleteDlqTasksResponse =
        value::to_message(value::first(result.as_ref())).unwrap();
    assert_eq!(response.messages_deleted, 4);
    let deletes = services.deletes.lock().unwrap();
    assert_eq!(deletes.len(), 1);
    let last = deletes[0].inclusive_max_task_metadata.as_ref().unwrap();
    assert_eq!(last.message_id, 9);
}

#[tokio::test]
async fn a_call_ends_with_its_attempt() {
    let services = Arc::new(Services {
        hangs: true,
        ..Default::default()
    });
    let context = context();
    context.cancel.cancel();
    let input = value::single(value::json(&DeleteParams::default()));
    let error = dlq(&services).delete(&context, Some(&input)).await;
    assert!(error.unwrap_err().is_canceled());
}

mod comparison;

#[tokio::test]
async fn scoped_rejections_precede_writes() {
    let services = failing([Status::not_found("unknown shard")]);
    let provider = Arc::new(dlq(&services));
    let mut default = Registry::new();
    assert!(register_scoped(&mut default, provider.clone(), Key::default()).is_err());
    assert_eq!(default.activity_names().count(), 0);
    assert_eq!(default.workflow_names().count(), 0);
    let (_, dedicated) = register_scoped(&mut default, provider, key()).unwrap();
    let mut ctx = context();
    ctx.info.activity_type = READ_TASKS.into();
    for token in [value::json("%%%"), value::json(&[256]), Default::default()] {
        let input = payload::payloads([value::json(&merge_params()), token]);
        let err = dedicated
            .dispatch_for_test(ctx.clone(), Some(input))
            .await
            .unwrap()
            .unwrap_err();
        assert!(err.failure().message.contains("unable to decode"));
    }
    assert_eq!(services.errors.lock().unwrap().len(), 1);
    ctx.info.activity_type = RE_ENQUEUE_TASKS.into();
    let tasks = [task(1, b"a"), task(2, b"b")].map(HistoryTaskJson::from);
    let input = payload::payloads([value::json(&merge_params()), value::json(&tasks)]);
    let err = dedicated
        .dispatch_for_test(ctx, Some(input))
        .await
        .unwrap()
        .unwrap_err();
    assert!(!err.is_retryable(&[]));
    assert_eq!(err.application_info().unwrap().r#type, INVALID_REQUEST);
    assert!(services.adds.lock().unwrap().is_empty());
    assert!(services.deletes.lock().unwrap().is_empty());
}
