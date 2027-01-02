//! Cassandra persistence for Matching and shard ownership.

mod connection;
mod execution;
mod factory;
mod nexus;
mod prepared;
mod queue_v2;
mod replication;
mod shard;
pub use connection::connect;
pub use factory::CassandraFactory;
pub use prepared::Prepared;
pub mod cluster;

pub mod metadata;
use std::sync::Arc;

use async_trait::async_trait;
use scylla::errors::{DbError, ExecutionError, PrepareError, RequestAttemptError};
use scylla::response::query_result::QueryResult;
use scylla::response::{PagingState, PagingStateResponse};
use scylla::statement::batch::Batch;
use scylla::statement::unprepared::Statement;
use scylla::value::CqlValue::{BigInt, Blob, Int, Text};
use scylla::value::{CqlValue, Row};
use temporal_persistence::store::TaskStore;
use temporal_persistence::types::*;
use temporal_persistence::{DataBlob, PersistenceError, Result, time};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Schema {
    Classic,
    Fair,
}

pub struct CassandraQueues {
    session: Prepared,
    schema: Schema,
}

impl CassandraQueues {
    pub fn new(session: impl Into<Prepared>, schema: Schema) -> Self {
        Self {
            session: session.into(),
            schema,
        }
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

/// Go's `gocql.ConvertError`. A timeout leaves the outcome of a write unknown.
/// It must not look like an unavailable store, which the manager tries again:
/// the second attempt could then report its own first write as a conflict.
fn driver_error(error: ExecutionError) -> PersistenceError {
    use PersistenceError::{ResourceExhausted, Timeout};
    let attempt = match &error {
        ExecutionError::LastAttemptError(attempt)
        | ExecutionError::PrepareError(PrepareError::AllAttemptsFailed {
            first_attempt: attempt,
        }) => attempt,
        ExecutionError::RequestTimeout(_) => return Timeout(error.to_string()),
        _ => return unavailable(error),
    };
    let exhausted = |cause| ResourceExhausted {
        cause,
        scope: ResourceExhaustedScope::System,
        msg: error.to_string(),
    };
    match attempt {
        RequestAttemptError::ResponseTimeout(_)
        | RequestAttemptError::DbError(DbError::WriteTimeout { .. }, _) => {
            Timeout(error.to_string())
        }
        RequestAttemptError::DbError(DbError::Overloaded, _) => {
            exhausted(ResourceExhaustedCause::SystemOverloaded)
        }
        RequestAttemptError::DbError(DbError::Invalid, reason)
            if reason
                .to_lowercase()
                .contains("disk usage exceeds failure threshold") =>
        {
            exhausted(ResourceExhaustedCause::PersistenceStorageLimit)
        }
        _ => unavailable(error),
    }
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

fn partition(id: &str, name: &str, kind: i32) -> Result<Vec<CqlValue>> {
    Ok(vec![
        CqlValue::Uuid(namespace(id)?),
        Text(name.into()),
        Int(kind),
    ])
}

fn row_type(subqueue: u32) -> CqlValue {
    Int((subqueue << 2) as i32)
}

impl CassandraQueues {
    async fn page(
        &self,
        query: String,
        args: Vec<CqlValue>,
        size: i32,
        token: &[u8],
    ) -> Result<(QueryResult, Vec<u8>)> {
        let mut statement = Statement::new(query);
        if size > 0 {
            statement.set_page_size(size);
        }
        let state = if token.is_empty() {
            PagingState::start()
        } else {
            PagingState::new_from_raw_bytes(token)
        };
        let (rows, next) = self
            .session
            .query_single_page(statement, args, state)
            .await
            .map_err(driver_error)?;
        let token = match next {
            PagingStateResponse::HasMorePages { state } => state
                .as_bytes_slice()
                .map(|bytes| bytes.to_vec())
                .unwrap_or_default(),
            PagingStateResponse::NoMorePages => Vec::new(),
        };
        Ok((rows, token))
    }

    async fn fenced(
        &self,
        mut batch: Batch,
        mut values: Vec<Vec<CqlValue>>,
        key: Vec<CqlValue>,
        range: i64,
        metadata: Option<&DataBlob>,
        operation: &str,
    ) -> Result<()> {
        let mut args = vec![BigInt(range)];
        let extra = if let Some(info) = metadata {
            args.extend([
                Blob(info.data.clone()),
                Text(info.encoding_type.as_str().into()),
            ]);
            ", task_queue = ?, task_queue_encoding = ?"
        } else {
            ""
        };
        batch.append_statement(Statement::new(format!(
            "UPDATE {} SET range_id = ?{extra} WHERE {PARTITION} AND {} IF range_id = ?",
            self.table(),
            self.key()
        )));
        let Text(name) = &key[1] else { unreachable!() };
        args.extend_from_slice(&key);
        args.push(BigInt(range));
        values.push(args);
        let result = self
            .session
            .batch(&batch, values)
            .await
            .map_err(driver_error)?;
        applied(result, operation, name)
    }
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
            .map_err(driver_error)?;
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
            .map_err(driver_error)?;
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
        applied(result.map_err(driver_error)?, "UpdateTaskQueue", name)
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
            .map_err(driver_error)?;
        applied(result, "DeleteTaskQueue", &request.task_queue)
    }

    async fn list_task_queue(&self, _: &ListTaskQueueRequest) -> Result<ListTaskQueueResponse> {
        Err(unavailable("unsupported operation"))
    }

    async fn create_tasks(&self, request: &CreateTasksRequest) -> Result<CreateTasksResponse> {
        let key = partition(
            &request.namespace_id,
            &request.task_queue,
            request.task_type,
        )?;
        let mut batch = Batch::default();
        let mut values = Vec::new();
        for task in &request.tasks {
            let mut args = key.clone();
            args.push(row_type(task.subqueue));
            let mut query = match self.schema {
                Schema::Classic => {
                    if task.task_pass != 0 {
                        return Err(PersistenceError::Internal(
                            "invalid non-fair queue task with pass number".into(),
                        ));
                    }
                    "INSERT INTO tasks (namespace_id,task_queue_name,task_queue_type,type,task_id,task,task_encoding) VALUES (?,?,?,?,?,?,?)".to_owned()
                }
                Schema::Fair => {
                    if task.task_pass == 0 {
                        return Err(PersistenceError::Internal(
                            "invalid fair queue task missing pass number".into(),
                        ));
                    }
                    args.push(BigInt(task.task_pass));
                    "INSERT INTO tasks_v2 (namespace_id,task_queue_name,task_queue_type,type,pass,task_id,task,task_encoding) VALUES (?,?,?,?,?,?,?,?)".to_owned()
                }
            };
            args.extend([
                BigInt(task.task_id),
                Blob(task.task.data.clone()),
                Text(task.task.encoding_type.as_str().into()),
            ]);
            if let Some(expiry) = task
                .expiry_time
                .filter(|expiry| self.schema == Schema::Classic && *expiry != time::zero())
            {
                let remaining = expiry - time::now();
                let ttl =
                    (remaining.num_seconds() + i64::from(remaining.subsec_nanos() > 0)).max(1);
                if ttl <= 315_360_000 {
                    query.push_str(" USING TTL ?");
                    args.push(Int(ttl as i32));
                }
            }
            batch.append_statement(Statement::new(query));
            values.push(args);
        }
        self.fenced(
            batch,
            values,
            key,
            request.range_id,
            request.update_metadata.then_some(&request.task_queue_info),
            "CreateTasks",
        )
        .await?;
        Ok(CreateTasksResponse {
            updated_metadata: request.update_metadata,
        })
    }

    async fn get_tasks(&self, request: &GetTasksRequest) -> Result<GetTasksResponse> {
        let mut args = partition(
            &request.namespace_id,
            &request.task_queue,
            request.task_type,
        )?;
        let kind = row_type(request.subqueue);
        let mut query = format!(
            "SELECT task_id, task, task_encoding FROM {} WHERE {PARTITION} AND ",
            self.table()
        );
        match self.schema {
            Schema::Classic => {
                if request.inclusive_min_pass != 0 {
                    return Err(PersistenceError::Internal(
                        "invalid GetTasks request on queue: InclusiveMinPass is not supported"
                            .into(),
                    ));
                }
                query.push_str("type=? AND task_id>=? AND task_id<?");
                args.extend([
                    kind,
                    BigInt(request.inclusive_min_task_id),
                    BigInt(request.exclusive_max_task_id),
                ]);
            }
            Schema::Fair => {
                if request.inclusive_min_pass < 1 {
                    return Err(PersistenceError::Internal(
                        "invalid GetTasks request on fair queue: InclusiveMinPass must be >= 1"
                            .into(),
                    ));
                }
                if request.exclusive_max_task_id != i64::MAX {
                    return Err(PersistenceError::Internal("invalid GetTasks request on fair queue: ExclusiveMaxTaskID is not supported".into()));
                }
                query.push_str("(type,pass,task_id)>=(?,?,?) AND (type,pass,task_id)<(?,?,?)");
                args.extend([
                    kind.clone(),
                    BigInt(request.inclusive_min_pass),
                    BigInt(request.inclusive_min_task_id),
                    kind,
                    BigInt(i64::MAX),
                    BigInt(i64::MAX),
                ]);
                if request.use_limit {
                    query.push_str(" LIMIT ?");
                    args.push(Int(request.page_size));
                }
            }
        }
        let (result, next_page_token) = self
            .page(query, args, request.page_size, &request.next_page_token)
            .await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let tasks = rows
            .rows::<(i64, Vec<u8>, String)>()
            .map_err(unavailable)?
            .map(|row| {
                let (_, data, encoding) = row.map_err(unavailable)?;
                Ok(DataBlob::from_row(data, &encoding))
            })
            .collect::<Result<_>>()?;
        Ok(GetTasksResponse {
            tasks,
            next_page_token,
        })
    }

    async fn complete_tasks_less_than(
        &self,
        request: &CompleteTasksLessThanRequest,
    ) -> Result<i64> {
        let key = partition(
            &request.namespace_id,
            &request.task_queue_name,
            request.task_type,
        )?;
        let mut args = key.clone();
        let kind = row_type(request.subqueue);
        let mut query = format!("DELETE FROM {} WHERE {PARTITION} AND ", self.table());
        match self.schema {
            Schema::Classic => {
                if request.exclusive_max_pass != 0 || request.condition_range_id != 0 {
                    return Err(PersistenceError::Internal(
                        "invalid CompleteTasksLessThan request on queue".into(),
                    ));
                }
                query.push_str("type=? AND task_id<?");
                args.extend([kind, BigInt(request.exclusive_max_task_id)]);
            }
            Schema::Fair => {
                if request.exclusive_max_pass < 1 {
                    return Err(PersistenceError::Internal(
                        "invalid CompleteTasksLessThan request on fair queue".into(),
                    ));
                }
                query.push_str("(type,pass,task_id)>=(?,?,?) AND (type,pass,task_id)<(?,?,?)");
                args.extend([
                    kind.clone(),
                    BigInt(0),
                    BigInt(0),
                    kind,
                    BigInt(request.exclusive_max_pass),
                    BigInt(request.exclusive_max_task_id),
                ]);
            }
        }
        if request.condition_range_id == 0 {
            self.session
                .query_unpaged(query, args)
                .await
                .map_err(driver_error)?;
        } else {
            let mut batch = Batch::default();
            batch.append_statement(Statement::new(query));
            self.fenced(
                batch,
                vec![args],
                key,
                request.condition_range_id,
                None,
                "CompleteTasksLessThan",
            )
            .await?;
        }
        Ok(UNKNOWN_NUM_ROWS_AFFECTED)
    }

    async fn get_task_queue_user_data(&self, id: &str, name: &str) -> Result<TaskQueueUserData> {
        let query = "SELECT data,data_encoding,version FROM task_queue_user_data \
                     WHERE namespace_id=? AND build_id='' AND task_queue_name=?";
        let result = self
            .session
            .query_unpaged(query, (namespace(id)?, name))
            .await
            .map_err(driver_error)?;
        let (data, encoding, version) = result
            .into_rows_result()
            .map_err(unavailable)?
            .maybe_first_row::<(Vec<u8>, String, i64)>()
            .map_err(unavailable)?
            .ok_or_else(|| {
                PersistenceError::NotFound(
                    "operation GetTaskQueueUserData encountered not found".into(),
                )
            })?;
        Ok(TaskQueueUserData {
            version,
            user_data: DataBlob::from_row(data, &encoding),
        })
    }

    async fn update_task_queue_user_data(
        &self,
        request: &mut UpdateTaskQueueUserDataRequest,
    ) -> Result<()> {
        let id = CqlValue::Uuid(namespace(&request.namespace_id)?);
        let mut batch = Batch::default();
        let mut values = Vec::new();
        for (name, update) in &mut request.updates {
            update.applied = false;
            update.conflicting = false;
            update.conflict_version = None;
            let queue = Text(name.clone());
            let data = Blob(update.user_data.data.clone());
            let encoding = Text(update.user_data.encoding_type.as_str().into());
            if update.version == 0 {
                batch.append_statement("INSERT INTO task_queue_user_data (namespace_id,build_id,task_queue_name,data,data_encoding,version) VALUES (?,'',?,?,?,1) IF NOT EXISTS");
                values.push(vec![id.clone(), queue.clone(), data, encoding]);
            } else {
                batch.append_statement("UPDATE task_queue_user_data SET data=?,data_encoding=?,version=? WHERE namespace_id=? AND build_id='' AND task_queue_name=? IF version=?");
                values.push(vec![
                    data,
                    encoding,
                    BigInt(update.version.wrapping_add(1)),
                    id.clone(),
                    queue.clone(),
                    BigInt(update.version),
                ]);
            }
            for build in &update.build_ids_added {
                batch.append_statement("INSERT INTO task_queue_user_data (namespace_id,build_id,task_queue_name) VALUES (?,?,?)");
                values.push(vec![id.clone(), Text(build.clone()), queue.clone()]);
            }
            for build in &update.build_ids_removed {
                batch.append_statement("DELETE FROM task_queue_user_data WHERE namespace_id=? AND build_id=? AND task_queue_name=?");
                values.push(vec![id.clone(), Text(build.clone()), queue.clone()]);
            }
        }
        if values.is_empty() {
            return Ok(());
        }
        let rows = self
            .session
            .batch(&batch, values)
            .await
            .map_err(driver_error)?
            .into_rows_result()
            .map_err(unavailable)?;
        let specs = rows.column_specs();
        let name_index = specs
            .iter()
            .position(|column| column.name() == "task_queue_name");
        let version_index = specs.iter().position(|column| column.name() == "version");
        for row in rows.rows::<Row>().map_err(unavailable)? {
            let row = row.map_err(unavailable)?;
            if matches!(row.columns.first(), Some(Some(CqlValue::Boolean(true)))) {
                for update in request.updates.values_mut() {
                    update.applied = true;
                }
                return Ok(());
            }
            let (Some(name_index), Some(version_index)) = (name_index, version_index) else {
                break;
            };
            if let (Some(Text(name)), Some(BigInt(version))) =
                (&row.columns[name_index], &row.columns[version_index])
                && let Some(update) = request.updates.get_mut(name)
                && update.version != *version
            {
                update.conflicting = true;
                update.conflict_version = Some(*version);
                return Err(PersistenceError::ConditionFailed(format!(
                    "Failed to update task queues: task queue {name:?} version {} != {version}",
                    update.version
                )));
            }
        }
        Err(PersistenceError::ConditionFailed(
            "Failed to update task queues: unknown conflict".into(),
        ))
    }

    async fn list_task_queue_user_data_entries(
        &self,
        request: &ListTaskQueueUserDataEntriesRequest,
    ) -> Result<ListTaskQueueUserDataEntriesResponse> {
        let query = "SELECT task_queue_name,data,data_encoding,version FROM task_queue_user_data \
                     WHERE namespace_id=? AND build_id=''";
        let args = vec![CqlValue::Uuid(namespace(&request.namespace_id)?)];
        let (result, next_page_token) = self
            .page(
                query.into(),
                args,
                request.page_size,
                &request.next_page_token,
            )
            .await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let entries = rows
            .rows::<(String, Vec<u8>, String, i64)>()
            .map_err(unavailable)?
            .map(|row| {
                let (task_queue, data, encoding, version) = row.map_err(unavailable)?;
                Ok(TaskQueueUserDataEntry {
                    task_queue,
                    data: DataBlob::from_row(data, &encoding),
                    version,
                })
            })
            .collect::<Result<_>>()?;
        Ok(ListTaskQueueUserDataEntriesResponse {
            entries,
            next_page_token,
        })
    }

    async fn get_task_queues_by_build_id(&self, id: &str, build: &str) -> Result<Vec<String>> {
        let args = vec![CqlValue::Uuid(namespace(id)?), Text(build.into())];
        let mut token = Vec::new();
        let mut names = Vec::new();
        loop {
            let query = "SELECT task_queue_name FROM task_queue_user_data WHERE namespace_id=? AND build_id=?";
            let (result, next) = self.page(query.into(), args.clone(), 100, &token).await?;
            let rows = result.into_rows_result().map_err(unavailable)?;
            for row in rows.rows::<(String,)>().map_err(unavailable)? {
                names.push(row.map_err(unavailable)?.0);
            }
            if next.is_empty() {
                return Ok(names);
            }
            token = next;
        }
    }

    async fn count_task_queues_by_build_id(&self, id: &str, build: &str) -> Result<i64> {
        let result = self
            .session
            .query_unpaged(
                "SELECT COUNT(*) FROM task_queue_user_data WHERE namespace_id=? AND build_id=?",
                (namespace(id)?, build),
            )
            .await
            .map_err(driver_error)?;
        Ok(result
            .into_rows_result()
            .map_err(unavailable)?
            .first_row::<(i64,)>()
            .map_err(unavailable)?
            .0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scylla::errors::WriteType;
    use scylla::statement::Consistency;
    use std::time::Duration;

    #[test]
    fn driver_errors_convert_like_go() {
        let db = |error, reason: &str| {
            driver_error(ExecutionError::LastAttemptError(
                RequestAttemptError::DbError(error, reason.into()),
            ))
        };
        let timeout = db(
            DbError::WriteTimeout {
                consistency: Consistency::LocalSerial,
                received: 1,
                required: 2,
                write_type: WriteType::Cas,
            },
            "coordinator",
        );
        assert!(
            matches!(&timeout, PersistenceError::Timeout(msg) if msg.contains("coordinator")),
            "{timeout:?}"
        );
        let lost = || RequestAttemptError::ResponseTimeout(Duration::from_secs(1));
        for error in [
            ExecutionError::LastAttemptError(lost()),
            ExecutionError::PrepareError(PrepareError::AllAttemptsFailed {
                first_attempt: lost(),
            }),
            ExecutionError::RequestTimeout(Duration::from_secs(1)),
        ] {
            let error = driver_error(error);
            assert!(matches!(error, PersistenceError::Timeout(_)), "{error:?}");
        }
        let overloaded = db(DbError::Overloaded, "busy");
        assert!(matches!(
            overloaded,
            PersistenceError::ResourceExhausted {
                cause: ResourceExhaustedCause::SystemOverloaded,
                scope: ResourceExhaustedScope::System,
                ..
            }
        ));
        let full = db(
            DbError::Invalid,
            "Guardrail violated: disk usage exceeds failure threshold",
        );
        assert!(matches!(
            full,
            PersistenceError::ResourceExhausted {
                cause: ResourceExhaustedCause::PersistenceStorageLimit,
                ..
            }
        ));
        for error in [
            db(DbError::Invalid, "bad query"),
            db(
                DbError::Unavailable {
                    consistency: Consistency::LocalQuorum,
                    required: 2,
                    alive: 1,
                },
                "",
            ),
            db(
                DbError::ReadTimeout {
                    consistency: Consistency::LocalQuorum,
                    received: 1,
                    required: 2,
                    data_present: false,
                },
                "",
            ),
            driver_error(ExecutionError::EmptyPlan),
        ] {
            assert!(
                matches!(error, PersistenceError::Unavailable(_)),
                "{error:?}"
            );
        }
    }
}
