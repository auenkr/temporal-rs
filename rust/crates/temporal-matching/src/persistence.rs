//! The stores of matching, on top of the task managers of the persistence layer.

use async_trait::async_trait;
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::task::{self, TaskManager};
use temporal_persistence::types::{
    CompleteTasksLessThanRequest, GetTaskQueueRequest, GetTasksRequest, UNKNOWN_NUM_ROWS_AFFECTED,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    AllocatedTaskInfo, VersionedTaskQueueUserData,
};

use crate::backlog::store::{
    CompleteTasks, GetTasks, NewTask, QueueId, Result, StoreError, StoredQueue, TaskStore,
};
use crate::error::Error;
use crate::user_data::UserDataStore;

impl From<PersistenceError> for StoreError {
    fn from(error: PersistenceError) -> Self {
        match error {
            PersistenceError::ConditionFailed(message) => Self::ConditionFailed(message),
            _ if error.is_cancelled() => Self::canceled(),
            _ => Self::Other(error.into()),
        }
    }
}

/// Fails instead of cutting off a number that the store cannot hold.
fn narrow<T: TryFrom<S>, S>(value: S) -> Result<T> {
    let narrowed = T::try_from(value);
    narrowed.map_err(|_| Error::internal("number out of range in a request to the store").into())
}

/// The manager of the classic tables, or the one for fairness.
#[async_trait]
impl TaskStore for TaskManager {
    async fn create_task_queue(&self, queue: &StoredQueue) -> Result<()> {
        Ok(Self::create_task_queue(self, queue.range_id, &queue.info).await?)
    }

    async fn get_task_queue(&self, id: &QueueId) -> Result<Option<StoredQueue>> {
        let request = GetTaskQueueRequest {
            namespace_id: id.namespace_id.clone(),
            task_queue: id.name.clone(),
            task_type: id.task_type,
        };
        match Self::get_task_queue(self, &request).await {
            Ok(queue) => Ok(Some(queue)),
            Err(PersistenceError::NotFound(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn update_task_queue(&self, queue: &StoredQueue, prev_range_id: i64) -> Result<()> {
        Ok(Self::update_task_queue(self, queue.range_id, &queue.info, prev_range_id).await?)
    }

    async fn create_tasks(
        &self,
        queue: &StoredQueue,
        tasks: &[NewTask],
        update_metadata: bool,
    ) -> Result<bool> {
        let tasks = tasks.iter().map(|new| {
            Ok(task::NewTask {
                task: AllocatedTaskInfo::clone(&new.task),
                subqueue: narrow(new.subqueue)?,
            })
        });
        let tasks = tasks.collect::<Result<Vec<_>>>()?;
        let mut queue = queue.clone();
        let response = Self::create_tasks(self, &mut queue, &tasks, update_metadata).await?;
        Ok(response.updated_metadata)
    }

    async fn get_tasks(&self, id: &QueueId, request: &GetTasks) -> Result<Vec<AllocatedTaskInfo>> {
        let request = GetTasksRequest {
            namespace_id: id.namespace_id.clone(),
            task_queue: id.name.clone(),
            task_type: id.task_type,
            inclusive_min_pass: request.min.pass,
            inclusive_min_task_id: request.min.id,
            exclusive_max_task_id: request.exclusive_max_id,
            subqueue: narrow(request.subqueue)?,
            page_size: narrow(request.page_size)?,
            use_limit: request.use_limit,
            next_page_token: Vec::new(),
        };
        Ok(Self::get_tasks(self, &request).await?.tasks)
    }

    async fn complete_tasks_less_than(
        &self,
        id: &QueueId,
        request: &CompleteTasks,
    ) -> Result<Option<i64>> {
        let request = CompleteTasksLessThanRequest {
            namespace_id: id.namespace_id.clone(),
            task_queue_name: id.name.clone(),
            task_type: id.task_type,
            exclusive_max_pass: request.max.pass,
            exclusive_max_task_id: request.max.id,
            subqueue: narrow(request.subqueue)?,
            limit: narrow(request.limit)?,
            condition_range_id: request.condition_range_id.unwrap_or(0),
        };
        let deleted = Self::complete_tasks_less_than(self, &request).await?;
        Ok((deleted != UNKNOWN_NUM_ROWS_AFFECTED).then_some(deleted))
    }
}

/// The manager of the classic tables. User data has no other ones.
#[async_trait]
impl UserDataStore for TaskManager {
    async fn get_user_data(
        &self,
        namespace_id: &str,
        task_queue: &str,
    ) -> crate::error::Result<Option<VersionedTaskQueueUserData>> {
        match self
            .get_task_queue_user_data(namespace_id, task_queue)
            .await
        {
            Ok(row) => Ok(Some(VersionedTaskQueueUserData {
                version: row.version,
                data: Some(row.data.into_message()),
            })),
            Err(PersistenceError::NotFound(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn count_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> crate::error::Result<i64> {
        Ok(Self::count_task_queues_by_build_id(self, namespace_id, build_id).await?)
    }
}
