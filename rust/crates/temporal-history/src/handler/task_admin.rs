//! History task inspection and point removal (api/listtasks and Handler.RemoveTask).
use temporal_persistence::types::{CompleteHistoryTaskRequest, GetHistoryTasksRequest};
use temporal_proto::temporal::server::api::{
    adminservice::v1::{ListHistoryTasksResponse, Task},
    history::v1::TaskKey,
    historyservice::v1::{
        ListTasksRequest, ListTasksResponse, RemoveTaskRequest, RemoveTaskResponse,
    },
};

use super::HistoryHandler;
use crate::constants::EMPTY_VERSION;
use crate::error::{Error, Result};
use crate::shard::ShardContext;
use crate::tasks::{Key, serialization};
use crate::time::{ZERO, time_value, to_proto_timestamp};

fn key(input: Option<TaskKey>, label: &str) -> Result<Key> {
    let Some(input) = input else {
        return Ok(Key::new(ZERO, 0));
    };
    let time = time_value(input.fire_time.as_ref());
    // Go's UnixNano wraps even for year one (an absent fire_time).
    let nanos = time
        .timestamp()
        .wrapping_mul(1_000_000_000)
        .wrapping_add(i64::from(time.timestamp_subsec_nanos()));
    if nanos < 0 {
        return Err(Error::invalid_argument(format!(
            "{label}: task key fire time must have unix nano value >= 0, got {nanos}"
        )));
    }
    if input.task_id < 0 {
        return Err(Error::invalid_argument(format!(
            "{label}: task key ID must >= 0, got {}",
            input.task_id
        )));
    }
    Ok(Key::new(time, input.task_id))
}

impl HistoryHandler {
    pub(super) async fn list_persisted_tasks(
        &self,
        input: ListTasksRequest,
    ) -> Result<ListTasksResponse> {
        let request = input.request.unwrap_or_default();
        let shard = self.controller.shard(request.shard_id)?;
        let _engine = shard.engine().await?;
        let services = self.controller.services();
        let category = services.categories.get(request.category).ok_or_else(|| {
            Error::invalid_argument(format!("unknown task category: {}", request.category))
        })?;
        let range = request.task_range.unwrap_or_default();
        let page = services
            .execution_manager
            .get_history_tasks(&GetHistoryTasksRequest {
                shard_id: request.shard_id,
                task_category: category,
                inclusive_min_task_key: key(range.inclusive_min_task_key, "invalid minTaskKey")?,
                exclusive_max_task_key: key(range.exclusive_max_task_key, "invalid maxTaskKey")?,
                batch_size: request.batch_size,
                next_page_token: request.next_page_token.into(),
            })
            .await?;
        let mut tasks = Vec::with_capacity(page.tasks.len());
        for row in page.tasks {
            // ExecutionManager.GetHistoryTasks takes the ID and scheduled time from the row.
            let task = serialization::deserialize(category, &row.blob)?;
            tasks.push(Task {
                task_id: row.key.task_id,
                task_type: task.task_type() as i32,
                fire_time: Some(to_proto_timestamp(row.key.fire_time)),
                version: task.version().unwrap_or(EMPTY_VERSION),
                namespace_id: task.workflow_key.namespace_id,
                workflow_id: task.workflow_key.workflow_id,
                run_id: task.workflow_key.run_id,
            });
        }
        Ok(ListTasksResponse {
            response: Some(ListHistoryTasksResponse {
                tasks,
                next_page_token: page.next_page_token.into(),
            }),
        })
    }

    pub(super) async fn remove_persisted_task(
        &self,
        input: RemoveTaskRequest,
    ) -> Result<RemoveTaskResponse> {
        let services = self.controller.services();
        let category = services.categories.get(input.category).ok_or_else(|| {
            Error::invalid_argument(format!("Invalid task category ID: {}", input.category))
        })?;
        let task_key = key(
            Some(TaskKey {
                fire_time: input.visibility_time,
                task_id: input.task_id,
            }),
            "Invalid task key",
        )?;
        services
            .execution_manager
            .complete_history_task(&CompleteHistoryTaskRequest {
                shard_id: input.shard_id,
                task_category: category,
                task_key,
                best_effort: false,
            })
            .await?;
        Ok(RemoveTaskResponse {})
    }
}
