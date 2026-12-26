//! Matching queue leases in the Cassandra `tasks` and `tasks_v2` partitions.

pub mod metadata;
use std::sync::Arc;

use async_trait::async_trait;
use scylla::client::session::Session;
use scylla::response::query_result::QueryResult;
use scylla::value::{CqlValue, Row};
use temporal_persistence::store::TaskStore;
use temporal_persistence::types::*;
use temporal_persistence::{DataBlob, PersistenceError, Result, time};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Schema {
    Classic,
    Fair,
}

pub struct CassandraQueues {
    session: Arc<Session>,
    schema: Schema,
}

impl CassandraQueues {
    pub fn new(session: Arc<Session>, schema: Schema) -> Self {
        Self { session, schema }
    }

    fn table(&self) -> &'static str {
        match self.schema {
            Schema::Classic => "tasks",
            Schema::Fair => "tasks_v2",
        }
    }

    fn key(&self) -> &'static str {
        match self.schema {
            Schema::Classic => "type = 1 AND task_id = -12345",
            Schema::Fair => "type = 1 AND pass = 0 AND task_id = -12345",
        }
    }
}

const PARTITION: &str = "namespace_id = ? AND task_queue_name = ? AND task_queue_type = ?";

fn unavailable(error: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Unavailable(error.to_string())
}

fn namespace(id: &str) -> Result<Uuid> {
    Uuid::parse_str(id).map_err(|error| PersistenceError::InvalidArgument(error.to_string()))
}

fn applied(result: QueryResult, operation: &str, queue: &str) -> Result<()> {
    let rows = result.into_rows_result().map_err(unavailable)?;
    let row = rows.first_row::<Row>().map_err(unavailable)?;
    match row.columns.first() {
        Some(Some(CqlValue::Boolean(true))) => Ok(()),
        Some(Some(CqlValue::Boolean(false))) => Err(PersistenceError::ConditionFailed(format!(
            "{operation}: conditional write failed for task queue {queue}"
        ))),
        _ => Err(unavailable("Cassandra did not return an applied flag")),
    }
}

fn unsupported() -> PersistenceError {
    PersistenceError::Unimplemented("Cassandra Matching task and user data rows".into())
}

#[async_trait]
impl TaskStore for CassandraQueues {
    fn name(&self) -> &str {
        "cassandra"
    }

    async fn create_task_queue(&self, request: &CreateTaskQueueRequest) -> Result<()> {
        let table = self.table();
        let (columns, values) = match self.schema {
            Schema::Classic => ("type, task_id", "1, -12345"),
            Schema::Fair => ("type, pass, task_id", "1, 0, -12345"),
        };
        let query = format!(
            "INSERT INTO {table} (namespace_id, task_queue_name, task_queue_type, {columns}, \
             range_id, task_queue, task_queue_encoding) VALUES (?, ?, ?, {values}, ?, ?, ?) IF NOT EXISTS"
        );
        let info = &request.task_queue_info;
        let args = (
            namespace(&request.namespace_id)?,
            &request.task_queue,
            request.task_type,
            request.range_id,
            &info.data,
            info.encoding_type.as_str(),
        );
        let result = self
            .session
            .query_unpaged(query, args)
            .await
            .map_err(unavailable)?;
        applied(result, "CreateTaskQueue", &request.task_queue)
    }

    async fn get_task_queue(&self, request: &GetTaskQueueRequest) -> Result<GetTaskQueueResponse> {
        let table = self.table();
        let key = self.key();
        let query = format!(
            "SELECT range_id, task_queue, task_queue_encoding FROM {table} WHERE {PARTITION} AND {key}"
        );
        let args = (
            namespace(&request.namespace_id)?,
            &request.task_queue,
            request.task_type,
        );
        let result = self
            .session
            .query_unpaged(query, args)
            .await
            .map_err(unavailable)?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let (range_id, data, encoding) = rows
            .maybe_first_row::<(i64, Vec<u8>, String)>()
            .map_err(unavailable)?
            .ok_or_else(|| {
                PersistenceError::NotFound("operation GetTaskQueue encountered not found".into())
            })?;
        Ok(GetTaskQueueResponse {
            range_id,
            task_queue_info: DataBlob::from_row(data, &encoding),
        })
    }

    async fn update_task_queue(&self, request: &UpdateTaskQueueRequest) -> Result<()> {
        let table = self.table();
        let key = self.key();
        let update = format!(
            "SET range_id = ?, task_queue = ?, task_queue_encoding = ? \
             WHERE {PARTITION} AND {key} IF range_id = ?"
        );
        let id = namespace(&request.namespace_id)?;
        let name = &request.task_queue;
        let kind = request.task_type;
        let data = &request.task_queue_info.data;
        let encoding = request.task_queue_info.encoding_type.as_str();
        let range = request.range_id;
        let prev = request.prev_range_id;
        let result = if self.schema == Schema::Classic && request.task_queue_kind == 2 {
            let ttl = request.expiry_time.map_or(0, |expiry| {
                let remaining = expiry - time::now();
                let seconds = remaining.num_seconds() + i64::from(remaining.subsec_nanos() > 0);
                seconds.clamp(i64::from(i32::MIN), 315_360_000) as i32
            });
            let query = format!(
                "BEGIN BATCH INSERT INTO tasks (namespace_id, task_queue_name, task_queue_type, type, task_id) \
                 VALUES (?, ?, ?, 1, -12345) USING TTL ?; UPDATE tasks USING TTL ? {update}; APPLY BATCH"
            );
            let args = (
                id, name, kind, ttl, ttl, range, data, encoding, id, name, kind, prev,
            );
            self.session.query_unpaged(query, args).await
        } else {
            let query = format!("UPDATE {table} {update}");
            let args = (range, data, encoding, id, name, kind, prev);
            self.session.query_unpaged(query, args).await
        };
        applied(result.map_err(unavailable)?, "UpdateTaskQueue", name)
    }

    async fn delete_task_queue(&self, request: &DeleteTaskQueueRequest) -> Result<()> {
        let table = self.table();
        let key = self.key();
        let query = format!("DELETE FROM {table} WHERE {PARTITION} AND {key} IF range_id = ?");
        let args = (
            namespace(&request.namespace_id)?,
            &request.task_queue,
            request.task_type,
            request.range_id,
        );
        let result = self
            .session
            .query_unpaged(query, args)
            .await
            .map_err(unavailable)?;
        applied(result, "DeleteTaskQueue", &request.task_queue)
    }

    async fn list_task_queue(&self, _: &ListTaskQueueRequest) -> Result<ListTaskQueueResponse> {
        Err(unavailable("unsupported operation"))
    }

    async fn create_tasks(&self, _: &CreateTasksRequest) -> Result<CreateTasksResponse> {
        Err(unsupported())
    }

    async fn get_tasks(&self, _: &GetTasksRequest) -> Result<GetTasksResponse> {
        Err(unsupported())
    }

    async fn complete_tasks_less_than(&self, _: &CompleteTasksLessThanRequest) -> Result<i64> {
        Err(unsupported())
    }

    async fn get_task_queue_user_data(&self, _: &str, _: &str) -> Result<TaskQueueUserData> {
        Err(unsupported())
    }

    async fn update_task_queue_user_data(
        &self,
        _: &mut UpdateTaskQueueUserDataRequest,
    ) -> Result<()> {
        Err(unsupported())
    }

    async fn list_task_queue_user_data_entries(
        &self,
        _: &ListTaskQueueUserDataEntriesRequest,
    ) -> Result<ListTaskQueueUserDataEntriesResponse> {
        Err(unsupported())
    }

    async fn get_task_queues_by_build_id(&self, _: &str, _: &str) -> Result<Vec<String>> {
        Err(unsupported())
    }

    async fn count_task_queues_by_build_id(&self, _: &str, _: &str) -> Result<i64> {
        Err(unsupported())
    }
}
