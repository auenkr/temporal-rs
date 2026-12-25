//! Dead letter queues of history tasks: `getdlqtasks`, `deletedlqtasks`, `listqueues` and
//! `addtasks` in `go/service/history/api`.

use std::collections::BTreeMap;

use temporal_persistence::manager::history_task_queue::{HistoryTaskQueueManager, QueueKey};
use temporal_persistence::tasks::CategoryRegistry;
use temporal_persistence::types::{
    PageRequest, QUEUE_V2_TYPE_HISTORY_DLQ, UNSPECIFIED_ARCHETYPE_ID, workflow_archetype_id,
};
use temporal_persistence::{DataBlob, PersistenceError};
use temporal_proto::temporal::server::api::common::v1::{
    HistoryDlqKey, HistoryDlqTask, HistoryDlqTaskMetadata, HistoryTask,
};
use temporal_proto::temporal::server::api::historyservice::v1::*;

use super::HistoryHandler;
use crate::error::{Error, Result};
use crate::shard::{self, ShardContext, TaskMap};
use crate::tasks::{Category, serialization};

/// All tasks of a request are in memory before the first one is written.
const MAX_TASKS_PER_REQUEST: usize = 1000;

fn invalid_page_size() -> Error {
    Error::invalid_argument("Invalid PageSize.")
}

fn task_category(id: i32, categories: &CategoryRegistry) -> Result<Category> {
    categories
        .get(id)
        .ok_or_else(|| Error::invalid_argument(format!("Invalid task category id: {id}")))
}

/// A missing key has category 0, which no server knows. Go panics without a key.
fn queue_key(key: Option<HistoryDlqKey>, categories: &CategoryRegistry) -> Result<QueueKey> {
    let key = key.unwrap_or_default();
    Ok(QueueKey {
        queue_type: QUEUE_V2_TYPE_HISTORY_DLQ,
        category: task_category(key.task_category, categories)?,
        source_cluster: key.source_cluster,
        target_cluster: key.target_cluster,
    })
}

async fn get_tasks(
    queues: &HistoryTaskQueueManager,
    categories: &CategoryRegistry,
    input: GetDlqTasksRequest,
) -> Result<GetDlqTasksResponse> {
    let key = queue_key(input.dlq_key, categories)?;
    if input.page_size <= 0 {
        return Err(invalid_page_size());
    }
    let page = PageRequest {
        page_size: input.page_size,
        next_page_token: input.next_page_token.into(),
    };
    let response = queues
        .read_tasks(&key, &page)
        .await
        .map_err(|e| Error::unavailable(format!("GetDLQTasks failed. Error: {e}")))?;
    let tasks = response.tasks.into_iter().map(|task| HistoryDlqTask {
        metadata: Some(HistoryDlqTaskMetadata {
            message_id: task.message_id,
        }),
        payload: Some(HistoryTask {
            shard_id: task.shard_id,
            blob: task.blob.map(Into::into),
        }),
    });
    Ok(GetDlqTasksResponse {
        dlq_tasks: tasks.collect(),
        next_page_token: response.next_page_token.into(),
    })
}

async fn delete_tasks(
    queues: &HistoryTaskQueueManager,
    categories: &CategoryRegistry,
    input: DeleteDlqTasksRequest,
) -> Result<DeleteDlqTasksResponse> {
    let key = queue_key(input.dlq_key, categories)?;
    let max = input
        .inclusive_max_task_metadata
        .ok_or_else(|| Error::invalid_argument("must supply inclusive_max_task_metadata"))?;
    let messages_deleted = queues.delete_tasks(&key, max.message_id).await?;
    Ok(DeleteDlqTasksResponse { messages_deleted })
}

async fn list_queues(
    queues: &HistoryTaskQueueManager,
    input: ListQueuesRequest,
) -> Result<ListQueuesResponse> {
    if input.page_size <= 0 {
        return Err(invalid_page_size());
    }
    let page = PageRequest {
        page_size: input.page_size,
        next_page_token: input.next_page_token.into(),
    };
    let response = queues
        .list_queues(input.queue_type, &page)
        .await
        .map_err(|e| match e {
            // The page size is valid, so it is the token.
            PersistenceError::InvalidPersistenceRequest(_) => {
                Error::invalid_argument("Invalid pagination token.")
            }
            e => Error::unavailable(format!("ListQueues failed. Error: {e}")),
        })?;
    let queues = response
        .queues
        .into_iter()
        .map(|queue| list_queues_response::QueueInfo {
            queue_name: queue.queue_name,
            message_count: queue.message_count,
            last_message_id: queue.last_message_id,
        });
    Ok(ListQueuesResponse {
        queues: queues.collect(),
        next_page_token: response.next_page_token.into(),
    })
}

/// Writes tasks to the queues of a shard, one write for each workflow. If one fails, those before
/// it stay.
pub(crate) async fn add_tasks(
    shard: &dyn ShardContext,
    input: AddTasksRequest,
) -> Result<AddTasksResponse> {
    let count = input.tasks.len();
    if count > MAX_TASKS_PER_REQUEST {
        return Err(Error::invalid_argument(format!(
            "Too many tasks in request: {count} > {MAX_TASKS_PER_REQUEST}"
        )));
    }
    if count == 0 {
        return Err(Error::invalid_argument("No tasks in request"));
    }
    let services = shard.services();
    let mut groups = BTreeMap::<_, TaskMap>::new();
    for (index, task) in input.tasks.into_iter().enumerate() {
        let category = task_category(task.category_id, &services.categories)?;
        let blob = task.blob.ok_or_else(|| {
            Error::invalid_argument(format!("Task blob is nil at index: {index}"))
        })?;
        let task = serialization::deserialize(category, &DataBlob::try_from(blob)?)?;
        let task_shard = task.shard_id(services.config.shard_count);
        if task_shard != input.shard_id {
            return Err(Error::invalid_argument(format!(
                "Task is for wrong shard: index = {index}, task shard = {task_shard}, \
                 request shard = {}",
                input.shard_id
            )));
        }
        let archetype_id = task
            .archetype_id()
            .filter(|id| *id != UNSPECIFIED_ARCHETYPE_ID)
            .unwrap_or_else(workflow_archetype_id);
        let key = &task.workflow_key;
        let group = (
            key.namespace_id.clone(),
            key.workflow_id.clone(),
            archetype_id,
        );
        let tasks = groups.entry(group).or_default();
        tasks.entry(category).or_default().push(task);
    }
    for ((namespace_id, workflow_id, archetype_id), tasks) in groups {
        let request = shard::AddTasksRequest {
            namespace_id,
            workflow_id,
            archetype_id,
            tasks,
        };
        shard.add_tasks(request).await?;
    }
    Ok(AddTasksResponse {})
}

impl HistoryHandler {
    fn categories(&self) -> &CategoryRegistry {
        &self.controller.services().categories
    }

    pub(super) async fn dlq_tasks(&self, input: GetDlqTasksRequest) -> Result<GetDlqTasksResponse> {
        get_tasks(&self.task_queues, self.categories(), input).await
    }

    pub(super) async fn delete_from_dlq(
        &self,
        input: DeleteDlqTasksRequest,
    ) -> Result<DeleteDlqTasksResponse> {
        delete_tasks(&self.task_queues, self.categories(), input).await
    }

    pub(super) async fn queues(&self, input: ListQueuesRequest) -> Result<ListQueuesResponse> {
        list_queues(&self.task_queues, input).await
    }

    pub(super) async fn add_to_shard(&self, input: AddTasksRequest) -> Result<AddTasksResponse> {
        let shard = self.controller.shard(input.shard_id)?;
        shard.engine().await?;
        add_tasks(shard.as_ref(), input).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use temporal_common::error::{ErrorKind, ServiceError};
    use temporal_persistence::Result;
    use temporal_persistence::store::QueueV2;
    use temporal_persistence::types::{QueueInfo, ReadMessagesResponse};

    use super::*;

    /// Fails every call with the error, or records it.
    #[derive(Default)]
    struct Queues {
        error: Option<PersistenceError>,
        calls: Mutex<Vec<(i32, String, i64)>>,
    }

    impl Queues {
        fn call(&self, queue_type: i32, name: &str, number: i64) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push((queue_type, name.into(), number));
            self.error.clone().map_or(Ok(()), Err)
        }
    }

    #[async_trait]
    impl QueueV2 for Queues {
        async fn enqueue_message(&self, _: i32, _: &str, _: &DataBlob) -> Result<i64> {
            unimplemented!()
        }

        async fn read_messages(
            &self,
            queue_type: i32,
            name: &str,
            page: &PageRequest,
        ) -> Result<ReadMessagesResponse> {
            self.call(queue_type, name, page.page_size.into())?;
            Ok(ReadMessagesResponse {
                messages: Vec::new(),
                next_page_token: page.next_page_token.clone(),
            })
        }

        async fn create_queue(&self, _: i32, _: &str) -> Result<()> {
            unimplemented!()
        }

        async fn range_delete_messages(
            &self,
            queue_type: i32,
            name: &str,
            max: i64,
        ) -> Result<Option<i64>> {
            self.call(queue_type, name, max)?;
            Ok(Some(max + 1))
        }

        async fn list_queues(
            &self,
            queue_type: i32,
            page: &PageRequest,
        ) -> Result<temporal_persistence::types::ListQueuesResponse> {
            self.call(queue_type, "", page.page_size.into())?;
            Ok(temporal_persistence::types::ListQueuesResponse {
                queues: vec![QueueInfo {
                    queue_name: "queue".into(),
                    message_count: 2,
                    last_message_id: 5,
                }],
                next_page_token: vec![1],
            })
        }
    }

    fn manager(error: Option<PersistenceError>) -> (Arc<Queues>, HistoryTaskQueueManager) {
        let queues = Arc::new(Queues {
            error,
            ..Default::default()
        });
        (queues.clone(), HistoryTaskQueueManager::new(queues))
    }

    fn key(task_category: i32) -> Option<HistoryDlqKey> {
        Some(HistoryDlqKey {
            task_category,
            source_cluster: "a".into(),
            target_cluster: "b".into(),
        })
    }

    fn get(category: i32, page_size: i32) -> GetDlqTasksRequest {
        GetDlqTasksRequest {
            dlq_key: key(category),
            page_size,
            next_page_token: vec![7].into(),
        }
    }

    #[track_caller]
    fn check(error: Error, kind: ErrorKind, message: &str) {
        let error = match error {
            Error::Service(error) => error,
            Error::Persistence(error) => ServiceError::from(error),
            error => panic!("{error:?}"),
        };
        assert_eq!((error.kind(), error.message()), (&kind, message));
    }

    #[tokio::test]
    async fn reads_and_deletes_the_queue_of_the_key() {
        let (queues, manager) = manager(None);
        let categories = CategoryRegistry::default();
        let read = get_tasks(&manager, &categories, get(1, 3)).await.unwrap();
        assert_eq!(read.next_page_token[..], [7]);
        let request = DeleteDlqTasksRequest {
            dlq_key: key(1),
            inclusive_max_task_metadata: Some(HistoryDlqTaskMetadata { message_id: 4 }),
        };
        let deleted = delete_tasks(&manager, &categories, request).await.unwrap();
        assert_eq!(deleted.messages_deleted, 5);
        let name = queue_key(key(1), &categories).unwrap().queue_name();
        let calls = queues.calls.lock().unwrap().clone();
        assert_eq!(calls, [(2, name.clone(), 3), (2, name, 4)]);
    }

    #[tokio::test]
    async fn refuses_bad_requests() {
        let (queues, manager) = manager(None);
        let categories = CategoryRegistry::default();
        // The category comes first.
        for (request, message) in [
            (get(99, 0), "Invalid task category id: 99"),
            (GetDlqTasksRequest::default(), "Invalid task category id: 0"),
            (get(1, 0), "Invalid PageSize."),
            (get(1, -1), "Invalid PageSize."),
        ] {
            let error = get_tasks(&manager, &categories, request).await.unwrap_err();
            check(error, ErrorKind::InvalidArgument, message);
        }
        for (category, message) in [
            (99, "Invalid task category id: 99"),
            (1, "must supply inclusive_max_task_metadata"),
        ] {
            let request = DeleteDlqTasksRequest {
                dlq_key: key(category),
                inclusive_max_task_metadata: None,
            };
            let error = delete_tasks(&manager, &categories, request)
                .await
                .unwrap_err();
            check(error, ErrorKind::InvalidArgument, message);
        }
        let error = list_queues(&manager, ListQueuesRequest::default())
            .await
            .unwrap_err();
        check(error, ErrorKind::InvalidArgument, "Invalid PageSize.");
        assert!(queues.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn only_deletion_keeps_the_error_of_the_store() {
        let categories = CategoryRegistry::default();
        let list = ListQueuesRequest {
            queue_type: 2,
            page_size: 1,
            ..Default::default()
        };
        let (_, missing) = manager(Some(PersistenceError::NotFound("gone".into())));
        let error = get_tasks(&missing, &categories, get(1, 1))
            .await
            .unwrap_err();
        let message = "GetDLQTasks failed. Error: gone";
        check(error, ErrorKind::Unavailable, message);
        let request = DeleteDlqTasksRequest {
            dlq_key: key(1),
            inclusive_max_task_metadata: Some(HistoryDlqTaskMetadata { message_id: 0 }),
        };
        let error = delete_tasks(&missing, &categories, request)
            .await
            .unwrap_err();
        check(error, ErrorKind::NotFound(Default::default()), "gone");
        let error = list_queues(&missing, list.clone()).await.unwrap_err();
        let message = "ListQueues failed. Error: gone";
        check(error, ErrorKind::Unavailable, message);

        let bad = PersistenceError::InvalidPersistenceRequest("token".into());
        let (_, invalid) = manager(Some(bad));
        let error = list_queues(&invalid, list).await.unwrap_err();
        let message = "Invalid pagination token.";
        check(error, ErrorKind::InvalidArgument, message);
    }

    #[tokio::test]
    async fn lists_queues_of_any_type() {
        let (queues, manager) = manager(None);
        let request = ListQueuesRequest {
            queue_type: 1,
            page_size: 9,
            ..Default::default()
        };
        let listed = list_queues(&manager, request).await.unwrap();
        assert_eq!(listed.next_page_token[..], [1]);
        let queue = &listed.queues[0];
        assert_eq!(queue.queue_name, "queue");
        assert_eq!((queue.message_count, queue.last_message_id), (2, 5));
        assert_eq!(queues.calls.lock().unwrap()[0], (1, String::new(), 9));
    }
}
