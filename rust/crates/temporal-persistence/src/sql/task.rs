//! Matching tasks and task queues (`go/common/persistence/sql/{task_queues,task_v1,task_v2}.go`).
//!
//! Tasks are inserted first and the lease row is locked last, so that a lost lease is noticed
//! right before the commit.

use std::sync::Arc;

use async_trait::async_trait;

use super::db::{args, convert_sql_error, values, Db, DbError, Dialect, Row, Tx, Value};
use super::task_queue_id::{boundaries, id_and_hash, partition_of};
use super::user_data;
use crate::error::{PersistenceError, Result};
use crate::store::TaskStore;
use crate::token::{self, gob::TaskQueuePageToken, MatchingTaskToken};
use crate::types::*;
use crate::uuid_bytes;

pub struct SqlTaskStore {
    db: Arc<Db>,
    /// Whether this is the fair (v2) store, which has its own tables.
    fair: bool,
    scan_partitions: u32,
}

fn type_name(task_type: i32) -> String {
    match task_type {
        0 => "Unspecified".into(),
        1 => "Workflow".into(),
        2 => "Activity".into(),
        3 => "Nexus".into(),
        other => other.to_string(),
    }
}

fn namespace(id: &str) -> Result<Vec<u8>> {
    uuid_bytes::parse(id).map_err(|e| PersistenceError::Internal(e.to_string()))
}

fn namespace_or_unavailable(id: &str) -> Result<Vec<u8>> {
    uuid_bytes::parse(id).map_err(|e| PersistenceError::Unavailable(e.to_string()))
}

fn task_queue(row: &Row) -> Result<GetTaskQueueResponse, DbError> {
    Ok(GetTaskQueueResponse {
        range_id: row.i64(0)?,
        task_queue_info: row.blob(1)?,
    })
}

impl SqlTaskStore {
    pub fn new(db: Arc<Db>, fair: bool, scan_partitions: u32) -> Self {
        Self {
            db,
            fair,
            scan_partitions,
        }
    }

    fn task_queues(&self) -> &'static str {
        if self.fair {
            "task_queues_v2"
        } else {
            "task_queues"
        }
    }

    async fn lock_task_queue(
        &self,
        tx: &mut Tx<'_>,
        id: &[u8],
        hash: u32,
        old_range_id: i64,
    ) -> Result<()> {
        let sql = format!(
            "SELECT range_id FROM {} WHERE range_hash = ? AND task_queue_id = ?{}",
            self.task_queues(),
            tx.dialect().for_update()
        );
        match tx
            .query_one(&sql, args![hash, id])
            .await
            .and_then(|r| r.i64(0))
        {
            Ok(range_id) if range_id == old_range_id => Ok(()),
            Ok(range_id) => Err(PersistenceError::ConditionFailed(format!(
                "Task queue range ID was {range_id} when it was should have been {old_range_id}"
            ))),
            Err(DbError::NoRows) => Err(PersistenceError::ConditionFailed(
                "Task queue does not exists".into(),
            )),
            Err(e) => Err(convert_sql_error(
                "lockTaskQueue",
                "",
                e,
            )),
        }
    }

    /// Validates the request and returns the first (pass, task ID) to read.
    fn first_task(&self, request: &GetTasksRequest) -> Result<(i64, i64)> {
        if self.fair {
            if request.inclusive_min_pass < 1 {
                return Err(PersistenceError::Internal(
                    "invalid GetTasks request on fair queue: InclusiveMinPass must be >= 1".into(),
                ));
            }
            if request.exclusive_max_task_id != i64::MAX {
                return Err(PersistenceError::Internal(
                    "invalid GetTasks request on fair queue: ExclusiveMaxTaskID is not supported"
                        .into(),
                ));
            }
        } else if request.inclusive_min_pass != 0 {
            return Err(PersistenceError::Internal(
                "invalid GetTasks request on queue: InclusiveMinPass is not supported".into(),
            ));
        }
        if request.next_page_token.is_empty() {
            return Ok((request.inclusive_min_pass, request.inclusive_min_task_id));
        }
        let token: MatchingTaskToken = token::decode_json(&request.next_page_token)?;
        if self.fair && token.task_pass < 1 {
            return Err(PersistenceError::Internal(
                "invalid token: missing TaskPass".into(),
            ));
        }
        Ok((token.task_pass, token.task_id))
    }

    /// Reads (pass, task ID, blob). Go's v2 query omits the pass, so its page tokens are refused
    /// by both servers. This one selects it.
    async fn select_tasks(
        &self,
        request: &GetTasksRequest,
        id: &[u8],
        hash: u32,
        (min_pass, min_task_id): (i64, i64),
    ) -> Result<Vec<Row>, DbError> {
        if self.fair {
            self.db
                .query(
                    "SELECT pass, task_id, data, data_encoding FROM tasks_v2 \
                     WHERE range_hash = ? AND task_queue_id = ? AND (pass, task_id) >= (?, ?) \
                     ORDER BY pass, task_id LIMIT ?",
                    args![hash, id, min_pass, min_task_id, request.page_size],
                )
                .await
        } else {
            self.db
                .query(
                    "SELECT 0, task_id, data, data_encoding FROM tasks \
                     WHERE range_hash = ? AND task_queue_id = ? AND task_id >= ? AND \
                     task_id < ? ORDER BY task_id LIMIT ?",
                    args![
                        hash,
                        id,
                        min_task_id,
                        request.exclusive_max_task_id,
                        request.page_size
                    ],
                )
                .await
        }
    }

    fn delete_tasks(
        &self,
        request: &CompleteTasksLessThanRequest,
        id: &[u8],
        hash: u32,
    ) -> (String, Vec<Value>) {
        let (table, below, order) = if self.fair {
            (
                "tasks_v2",
                "(pass, task_id) < (?, ?)",
                "task_queue_id, pass, task_id",
            )
        } else {
            ("tasks", "task_id < ?", "task_queue_id, task_id")
        };
        let mut limits = Vec::new();
        if self.fair {
            limits.push(request.exclusive_max_pass.into());
        }
        limits.extend(args![request.exclusive_max_task_id, request.limit]);
        let mut args = args![hash, id];
        let filter = "range_hash = ? AND task_queue_id = ?";
        let sql = if self.db.dialect() == Dialect::MySql {
            format!("DELETE FROM {table} WHERE {filter} AND {below} ORDER BY {order} LIMIT ?")
        } else {
            args.extend(args![hash, id]);
            format!(
                "DELETE FROM {table} WHERE {filter} AND task_id IN (SELECT task_id FROM {table} \
                 WHERE {filter} AND {below} ORDER BY {order} LIMIT ?)"
            )
        };
        args.extend(limits);
        (sql, args)
    }
}

#[async_trait]
impl TaskStore for SqlTaskStore {
    fn name(&self) -> &str {
        self.db.plugin_name()
    }

    async fn create_task_queue(&self, request: &CreateTaskQueueRequest) -> Result<()> {
        let ns = namespace(&request.namespace_id)?;
        let (id, hash) = id_and_hash(&ns, &request.task_queue, request.task_type, 0);
        self.db
            .exec(
                &format!(
                    "INSERT INTO {} (range_hash, task_queue_id, range_id, data, data_encoding) \
                     VALUES (?, ?, ?, ?, ?)",
                    self.task_queues()
                ),
                args![
                    hash,
                    id,
                    request.range_id,
                    &request.task_queue_info.data,
                    request.task_queue_info.encoding_type.as_str()
                ],
            )
            .await
            .map(|_| ())
            .map_err(|e| match e {
                DbError::Dup(m) => PersistenceError::ConditionFailed(m),
                e => PersistenceError::Unavailable(format!(
                    "CreateTaskQueue operation failed. Failed to make task queue {} of type {}. \
                     Error: {e}",
                    request.task_queue,
                    type_name(request.task_type)
                )),
            })
    }

    async fn get_task_queue(&self, request: &GetTaskQueueRequest) -> Result<GetTaskQueueResponse> {
        let ns = namespace(&request.namespace_id)?;
        let (id, hash) = id_and_hash(&ns, &request.task_queue, request.task_type, 0);
        let (name, kind) = (&request.task_queue, type_name(request.task_type));
        self.db
            .query_one(
                &format!(
                    "SELECT range_id, data, data_encoding FROM {} \
                     WHERE range_hash = ? AND task_queue_id = ?",
                    self.task_queues()
                ),
                args![hash, id],
            )
            .await
            .and_then(|r| task_queue(&r))
            .map_err(|e| match e {
                DbError::NoRows => PersistenceError::NotFound(format!(
                    "GetTaskQueue operation failed. TaskQueue: {name}, TaskQueueType: {kind}, \
                     Error: {e}"
                )),
                e => convert_sql_error(
                    "GetTaskQueue",
                    &format!("failed to check if task queue {name} of type {kind} existed"),
                    e,
                ),
            })
    }

    async fn update_task_queue(&self, request: &UpdateTaskQueueRequest) -> Result<()> {
        const OP: &str = "UpdateTaskQueue";
        let ns = namespace(&request.namespace_id)?;
        let (id, hash) = id_and_hash(&ns, &request.task_queue, request.task_type, 0);
        let mut tx = self.db.begin(OP).await?;
        let result = async {
            self.lock_task_queue(&mut tx, &id, hash, request.prev_range_id)
                .await?;
            let rows = tx
                .exec(
                    &format!(
                        "UPDATE {} SET range_id = ?, data = ?, data_encoding = ? \
                         WHERE range_hash = ? AND task_queue_id = ?",
                        self.task_queues()
                    ),
                    args![
                        request.range_id,
                        &request.task_queue_info.data,
                        request.task_queue_info.encoding_type.as_str(),
                        hash,
                        &id
                    ],
                )
                .await?;
            if rows != 1 {
                return Err(PersistenceError::Other(format!(
                    "{rows} rows were affected instead of 1"
                )));
            }
            Ok(())
        }
        .await;
        tx.finish(OP, result).await
    }

    async fn list_task_queue(
        &self,
        request: &ListTaskQueueRequest,
    ) -> Result<ListTaskQueueResponse> {
        if request.page_size <= 0 {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "ListTaskQueue: page size must be positive".into(),
            ));
        }
        let token = if request.page_token.is_empty() {
            TaskQueuePageToken::default()
        } else {
            TaskQueuePageToken::decode(&request.page_token).map_err(|e| {
                PersistenceError::Internal(format!("error deserializing page token: {e}"))
            })?
        };
        let sql = format!(
            "SELECT range_id, data, data_encoding, task_queue_id FROM {} \
             WHERE range_hash >= ? AND range_hash <= ? AND task_queue_id > ? \
             ORDER BY task_queue_id ASC LIMIT ?",
            self.task_queues()
        );
        let unavailable = |e: DbError| PersistenceError::Unavailable(e.to_string());

        let mut after = token.min_task_queue_id;
        let mut rows = Vec::new();
        let (mut first_hash, mut last_hash) = (0, 0);
        for partition in partition_of(token.min_range_hash, self.scan_partitions)
            ..self.scan_partitions
        {
            (first_hash, last_hash) = boundaries(partition, self.scan_partitions);
            first_hash = first_hash.max(token.min_range_hash);
            // Only the partition the token points into continues after its last ID.
            let after = std::mem::take(&mut after);
            rows = self
                .db
                .query(&sql, args![first_hash, last_hash, after, request.page_size])
                .await
                .map_err(unavailable)?;
            if !rows.is_empty() {
                break;
            }
        }

        let next = match rows.last() {
            Some(last) if rows.len() as i64 >= i64::from(request.page_size) => {
                Some(TaskQueuePageToken {
                    min_range_hash: first_hash,
                    min_task_queue_id: last.bytes(3).map_err(unavailable)?,
                })
            }
            _ if last_hash < u32::MAX => Some(TaskQueuePageToken {
                min_range_hash: last_hash + 1,
                min_task_queue_id: Vec::new(),
            }),
            _ => None,
        };
        Ok(ListTaskQueueResponse {
            items: rows
                .iter()
                .map(task_queue)
                .collect::<Result<_, _>>()
                .map_err(unavailable)?,
            next_page_token: next.map(|t| t.encode()).unwrap_or_default(),
        })
    }

    async fn delete_task_queue(&self, request: &DeleteTaskQueueRequest) -> Result<()> {
        let ns = namespace_or_unavailable(&request.namespace_id)?;
        let (id, hash) = id_and_hash(&ns, &request.task_queue, request.task_type, 0);
        let rows = self
            .db
            .exec(
                &format!(
                    "DELETE FROM {} WHERE range_hash = ? AND task_queue_id = ? AND range_id = ?",
                    self.task_queues()
                ),
                args![hash, id, request.range_id],
            )
            .await
            .map_err(|e| PersistenceError::Unavailable(e.to_string()))?;
        if rows != 1 {
            return Err(PersistenceError::ConditionFailed(format!(
                "delete failed: {rows} rows affected instead of 1"
            )));
        }
        Ok(())
    }

    async fn create_tasks(&self, request: &CreateTasksRequest) -> Result<CreateTasksResponse> {
        const OP: &str = "CreateTasks";
        let ns = namespace_or_unavailable(&request.namespace_id)?;
        let mut args = Vec::with_capacity(request.tasks.len() * 6);
        for task in &request.tasks {
            let (id, hash) =
                id_and_hash(&ns, &request.task_queue, request.task_type, task.subqueue);
            args.extend(args![hash, id, task.task_id]);
            if self.fair {
                args.push(task.task_pass.into());
            }
            args.extend(args![&task.task.data, task.task.encoding_type.as_str()]);
        }
        let n = request.tasks.len();
        let sql = if self.fair {
            format!(
                "INSERT INTO tasks_v2 (range_hash, task_queue_id, task_id, pass, data, \
                 data_encoding) VALUES {}",
                values(n, 6)
            )
        } else {
            format!(
                "INSERT INTO tasks (range_hash, task_queue_id, task_id, data, data_encoding) \
                 VALUES {}",
                values(n, 5)
            )
        };
        let (id, hash) = id_and_hash(&ns, &request.task_queue, request.task_type, 0);
        let mut tx = self.db.begin(OP).await?;
        let result = async {
            if n > 0 {
                tx.exec(&sql, args).await?;
            }
            self.lock_task_queue(&mut tx, &id, hash, request.range_id)
                .await
        }
        .await;
        tx.finish(OP, result).await?;
        Ok(CreateTasksResponse {
            updated_metadata: false,
        })
    }

    async fn get_tasks(&self, request: &GetTasksRequest) -> Result<GetTasksResponse> {
        let from = self.first_task(request)?;
        let ns = namespace_or_unavailable(&request.namespace_id)?;
        let (id, hash) = id_and_hash(
            &ns,
            &request.task_queue,
            request.task_type,
            request.subqueue,
        );
        let failed = |e| convert_sql_error("GetTasks", "failed to get rows", e);
        let rows = self
            .select_tasks(request, &id, hash, from)
            .await
            .map_err(failed)?;
        let mut response = GetTasksResponse {
            tasks: rows
                .iter()
                .map(|r| r.blob(2))
                .collect::<Result<_, _>>()
                .map_err(failed)?,
            next_page_token: Vec::new(),
        };
        if let Some(last) = rows.last()
            && rows.len() as i64 == i64::from(request.page_size)
        {
            let task_pass = last.i64(0).map_err(failed)?;
            let task_id = last.i64(1).map_err(failed)?.wrapping_add(1);
            if self.fair || task_id < request.exclusive_max_task_id {
                response.next_page_token =
                    token::encode_json(&MatchingTaskToken { task_pass, task_id })?;
            }
        }
        Ok(response)
    }

    async fn complete_tasks_less_than(
        &self,
        request: &CompleteTasksLessThanRequest,
    ) -> Result<i64> {
        const OP: &str = "CompleteTasksLessThan";
        if self.fair && request.exclusive_max_pass < 1 {
            return Err(PersistenceError::Internal(
                "invalid CompleteTasksLessThan request on fair queue".into(),
            ));
        }
        if !self.fair && (request.exclusive_max_pass != 0 || request.condition_range_id != 0) {
            return Err(PersistenceError::Internal(
                "invalid CompleteTasksLessThan request on queue".into(),
            ));
        }
        let ns = namespace_or_unavailable(&request.namespace_id)?;
        if request.limit == 0 {
            return Err(PersistenceError::Unavailable(format!(
                "{OP}: missing limit parameter"
            )));
        }
        let (name, task_type) = (&request.task_queue_name, request.task_type);
        let (id, hash) = id_and_hash(&ns, name, task_type, request.subqueue);
        let (sql, args) = self.delete_tasks(request, &id, hash);
        if request.condition_range_id == 0 {
            return self
                .db
                .exec(&sql, args)
                .await
                .map_err(|e| convert_sql_error(OP, "", e));
        }

        let (lease_id, lease_hash) = id_and_hash(&ns, name, task_type, 0);
        let mut tx = self.db.begin(OP).await?;
        let result = async {
            self.lock_task_queue(&mut tx, &lease_id, lease_hash, request.condition_range_id)
                .await?;
            Ok(tx.exec(&sql, args).await?)
        }
        .await;
        tx.finish(OP, result).await
    }

    async fn get_task_queue_user_data(
        &self,
        namespace_id: &str,
        task_queue: &str,
    ) -> Result<TaskQueueUserData> {
        user_data::get(&self.db, namespace_id, task_queue).await
    }

    async fn update_task_queue_user_data(
        &self,
        request: &mut UpdateTaskQueueUserDataRequest,
    ) -> Result<()> {
        user_data::update(&self.db, request).await
    }

    async fn list_task_queue_user_data_entries(
        &self,
        request: &ListTaskQueueUserDataEntriesRequest,
    ) -> Result<ListTaskQueueUserDataEntriesResponse> {
        user_data::list(&self.db, request).await
    }

    async fn get_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<Vec<String>> {
        user_data::by_build_id(&self.db, namespace_id, build_id).await
    }

    async fn count_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<i64> {
        user_data::count_by_build_id(&self.db, namespace_id, build_id).await
    }
}
