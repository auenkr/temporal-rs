//! `go/common/persistence/sql/execution_tasks.go` and the task inserts of `execution_util.go`.

use super::db::{Db, DbError, Dialect, Tx, Value, args, values};
use super::execution::SqlExecutionStore;
use super::shard::read_lock_shard;
use crate::error::{PersistenceError, Result};
use crate::tasks::*;
use crate::time::{from_sql, to_sql};
use crate::token::{ScheduledTaskToken, decode_i64, decode_json, encode_i64, encode_json};
use crate::types::*;

/// Where the tasks of a category live. Four categories are older than the general tables and have
/// their own. The texts are the start of Go's error messages.
struct TaskTable {
    name: &'static str,
    /// Set for the general tables, which have a `category_id` column.
    category_id: Option<i32>,
    scheduled: bool,
    select_error: String,
    complete_error: String,
    range_error: String,
    token_error: String,
    insert_error: &'static str,
    /// The table name in Go's insert error, which is not always the right one.
    insert_table: &'static str,
}

impl TaskTable {
    fn of(category: Category) -> Self {
        let legacy = |name: &'static str, task: &str, insert_error, insert_table| Self {
            name,
            category_id: None,
            scheduled: category.category_type == CategoryType::Scheduled,
            select_error: format!("Get{task}Tasks operation failed. Select failed. Error"),
            complete_error: format!("Complete{task}Task operation failed. Error"),
            range_error: format!("RangeComplete{task}Task operation failed. Error"),
            token_error: "error deserializing timerTaskPageToken".into(),
            insert_error,
            insert_table,
        };
        let id = category.id;
        match (category.category_type, id) {
            (CategoryType::Immediate, CATEGORY_ID_TRANSFER) => legacy(
                "transfer_tasks",
                "Transfer",
                "createTransferTasks",
                "transfer_tasks",
            ),
            (CategoryType::Immediate, CATEGORY_ID_VISIBILITY) => legacy(
                "visibility_tasks",
                "Visibility",
                "createTransferTasks",
                "transfer_tasks",
            ),
            (CategoryType::Immediate, CATEGORY_ID_REPLICATION) => Self {
                select_error: "GetReplicationTasks operation failed. Select failed".into(),
                ..legacy(
                    "replication_tasks",
                    "Replication",
                    "createReplicationTasks",
                    "transfer_tasks",
                )
            },
            (CategoryType::Scheduled, CATEGORY_ID_TIMER) => {
                legacy("timer_tasks", "Timer", "createTimerTasks", "timer_tasks")
            }
            (category_type, _) => {
                let scheduled = category_type == CategoryType::Scheduled;
                let (name, range, insert_error) = if scheduled {
                    (
                        "history_scheduled_tasks",
                        "RangeCompleteHistoryTask",
                        "createScheduledTasks",
                    )
                } else {
                    (
                        "history_immediate_tasks",
                        "RangeCompleteTransferTask",
                        "createImmediateTasks",
                    )
                };
                Self {
                    name,
                    category_id: Some(id),
                    scheduled,
                    select_error: format!(
                        "GetHistoryTasks operation failed. Select failed. CategoryID: {id}. Error"
                    ),
                    complete_error: format!(
                        "CompleteHistoryTask operation failed. CategoryID: {id}. Error"
                    ),
                    range_error: format!("{range} operation failed. CategoryID: {id}. Error"),
                    token_error: format!(
                        "categoryID: {id}. error deserializing scheduledTaskPageToken"
                    ),
                    insert_error,
                    insert_table: name,
                }
            }
        }
    }

    /// The filter on the leading key columns.
    fn filter(&self, shard_id: i32) -> (&'static str, Vec<Value>) {
        match self.category_id {
            Some(id) => ("shard_id = ? AND category_id = ?", args![shard_id, id]),
            None => ("shard_id = ?", args![shard_id]),
        }
    }
}

fn unavailable(prefix: &str, e: DbError) -> PersistenceError {
    PersistenceError::Unavailable(format!("{prefix}: {e}"))
}

/// Deletes a key range, at most `limit` rows of it if given.
fn range_delete_sql(
    dialect: Dialect,
    table: &str,
    filter: &str,
    key: &str,
    limited: bool,
) -> String {
    match (limited, dialect) {
        (false, _) => format!("DELETE FROM {table} WHERE {filter}"),
        // ARRAY() runs the subquery once, so that LIMIT holds. FOR UPDATE skips rows a concurrent
        // deleter took instead of counting them, so a short batch means the range is empty.
        (true, Dialect::Postgres) => format!(
            "DELETE FROM {table} WHERE ctid = ANY(ARRAY(SELECT ctid FROM {table} \
             WHERE {filter} ORDER BY {key} LIMIT ? FOR UPDATE))"
        ),
        (true, Dialect::MySql) => {
            format!("DELETE FROM {table} WHERE {filter} ORDER BY {key} LIMIT ?")
        }
        (true, Dialect::Sqlite) => format!(
            "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} \
             WHERE {filter} ORDER BY {key} LIMIT ?)"
        ),
    }
}

/// Reads `task_id, data, data_encoding` rows in `[min, max)`.
async fn select_immediate(
    db: &Db,
    table: &str,
    filter: &str,
    mut args: Vec<Value>,
    (min, max): (i64, i64),
    limit: i32,
) -> Result<Vec<HistoryTask>, DbError> {
    args.extend(args![min, max, limit]);
    let sql = format!(
        "SELECT task_id, data, data_encoding FROM {table} \
         WHERE {filter} AND task_id >= ? AND task_id < ? ORDER BY task_id LIMIT ?"
    );
    db.query(&sql, args)
        .await?
        .iter()
        .map(|row| {
            Ok(HistoryTask {
                key: Key::immediate(row.i64(0)?),
                blob: row.blob(1)?,
            })
        })
        .collect()
}

fn immediate_range(request: &GetHistoryTasksRequest) -> Result<(i64, i64)> {
    let min = if request.next_page_token.is_empty() {
        request.inclusive_min_task_key.task_id
    } else {
        decode_i64(&request.next_page_token)?
    };
    Ok((min, request.exclusive_max_task_key.task_id))
}

fn is_full(tasks: &[HistoryTask], batch_size: i32) -> bool {
    tasks.len() as i64 == i64::from(batch_size)
}

fn immediate_page(tasks: Vec<HistoryTask>, max: i64, batch_size: i32) -> GetHistoryTasksResponse {
    let next_page_token = match tasks.last() {
        // The last ID is below `max`, so adding one cannot overflow.
        Some(last) if is_full(&tasks, batch_size) && last.key.task_id + 1 < max => {
            encode_i64(last.key.task_id + 1)
        }
        _ => Vec::new(),
    };
    GetHistoryTasksResponse {
        tasks,
        next_page_token,
    }
}

/// Inserts the new tasks of a workflow write.
pub(super) async fn insert_tasks(
    tx: &mut Tx<'_>,
    shard_id: i32,
    tasks: &HistoryTasks,
) -> Result<()> {
    for (category, tasks) in tasks {
        if tasks.is_empty() {
            continue;
        }
        let table = TaskTable::of(*category);
        let mut columns = vec!["shard_id"];
        if table.category_id.is_some() {
            columns.push("category_id");
        }
        if table.scheduled {
            columns.push("visibility_timestamp");
        }
        columns.extend(["task_id", "data", "data_encoding"]);
        let mut args = Vec::with_capacity(tasks.len() * columns.len());
        for task in tasks {
            args.push(shard_id.into());
            args.extend(table.category_id.map(Value::from));
            if table.scheduled {
                args.push(to_sql(task.key.fire_time).into());
            }
            args.extend(args![
                task.key.task_id,
                &task.blob.data,
                task.blob.encoding_type.as_str()
            ]);
        }
        let sql = format!(
            "INSERT INTO {} ({}) VALUES {}",
            table.name,
            columns.join(", "),
            values(tasks.len(), columns.len())
        );
        let op = table.insert_error;
        let rows = tx
            .exec(&sql, args)
            .await
            .map_err(|e| unavailable(&format!("{op} failed. Error"), e))?;
        if rows != tasks.len() as i64 {
            return Err(PersistenceError::Unavailable(format!(
                "{op} failed. Inserted {rows} instead of {} rows into {}. Error: <nil>",
                tasks.len(),
                table.insert_table
            )));
        }
    }
    Ok(())
}

impl SqlExecutionStore {
    pub(super) async fn add_tasks(&self, request: &AddHistoryTasksRequest) -> Result<()> {
        const OP: &str = "AddHistoryTasks";
        let mut tx = self.db.begin(OP).await?;
        let result = async {
            read_lock_shard(&mut tx, request.shard_id, request.range_id).await?;
            insert_tasks(&mut tx, request.shard_id, &request.tasks).await
        }
        .await;
        tx.finish(OP, result).await
    }

    pub(super) async fn get_tasks(
        &self,
        request: &GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        let table = TaskTable::of(request.task_category);
        let (filter, args) = table.filter(request.shard_id);
        if table.scheduled {
            return self
                .get_scheduled_tasks(request, &table, filter, args)
                .await;
        }
        let range = immediate_range(request)?;
        let tasks = select_immediate(
            &self.db,
            table.name,
            filter,
            args,
            range,
            request.batch_size,
        )
        .await
        .map_err(|e| unavailable(&table.select_error, e))?;
        Ok(immediate_page(tasks, range.1, request.batch_size))
    }

    async fn get_scheduled_tasks(
        &self,
        request: &GetHistoryTasksRequest,
        table: &TaskTable,
        filter: &str,
        mut args: Vec<Value>,
    ) -> Result<GetHistoryTasksResponse> {
        let from = if request.next_page_token.is_empty() {
            ScheduledTaskToken {
                task_id: i64::MIN,
                timestamp: request.inclusive_min_task_key.fire_time,
            }
        } else {
            decode_json(&request.next_page_token)
                .map_err(|e| PersistenceError::Internal(format!("{}: {e}", table.token_error)))?
        };
        let min_time = to_sql(from.timestamp);
        let max_time = to_sql(request.exclusive_max_task_key.fire_time);
        let range = match self.db.dialect() {
            Dialect::Postgres => {
                args.extend(args![min_time, from.task_id]);
                "(visibility_timestamp, task_id) >= (?, ?)"
            }
            Dialect::MySql | Dialect::Sqlite => {
                args.extend(args![min_time, from.task_id, min_time]);
                "((visibility_timestamp >= ? AND task_id >= ?) OR visibility_timestamp > ?)"
            }
        };
        args.extend(args![max_time, request.batch_size]);
        let sql = format!(
            "SELECT visibility_timestamp, task_id, data, data_encoding FROM {} \
             WHERE {filter} AND {range} AND visibility_timestamp < ? \
             ORDER BY visibility_timestamp, task_id LIMIT ?",
            table.name
        );
        let tasks = self
            .db
            .query(&sql, args)
            .await
            .and_then(|rows| {
                rows.iter()
                    .map(|row| {
                        Ok(HistoryTask {
                            key: Key::new(from_sql(row.time(0)?), row.i64(1)?),
                            blob: row.blob(2)?,
                        })
                    })
                    .collect::<Result<Vec<_>, DbError>>()
            })
            .map_err(|e| unavailable(&table.select_error, e))?;
        let next_page_token = match tasks.last() {
            Some(last) if is_full(&tasks, request.batch_size) => {
                encode_json(&ScheduledTaskToken {
                    task_id: last.key.task_id.wrapping_add(1),
                    timestamp: last.key.fire_time,
                })?
            }
            _ => Vec::new(),
        };
        Ok(GetHistoryTasksResponse {
            tasks,
            next_page_token,
        })
    }

    pub(super) async fn complete_task(&self, request: &CompleteHistoryTaskRequest) -> Result<()> {
        // A later range completion deletes the row.
        if request.best_effort {
            return Ok(());
        }
        let table = TaskTable::of(request.task_category);
        let (filter, mut args) = table.filter(request.shard_id);
        let key = if table.scheduled {
            args.push(to_sql(request.task_key.fire_time).into());
            "visibility_timestamp = ? AND task_id = ?"
        } else {
            "task_id = ?"
        };
        args.push(request.task_key.task_id.into());
        let sql = format!("DELETE FROM {} WHERE {filter} AND {key}", table.name);
        self.db
            .exec(&sql, args)
            .await
            .map(|_| ())
            .map_err(|e| unavailable(&table.complete_error, e))
    }

    /// Each batch commits on its own, so rows deleted before a timeout stay deleted.
    pub(super) async fn range_complete_tasks(
        &self,
        request: &RangeCompleteHistoryTasksRequest,
    ) -> Result<()> {
        let table = TaskTable::of(request.task_category);
        let (filter, mut args) = table.filter(request.shard_id);
        let (min, max) = (
            request.inclusive_min_task_key,
            request.exclusive_max_task_key,
        );
        let (range, key) = if table.scheduled {
            args.extend(args![to_sql(min.fire_time), to_sql(max.fire_time)]);
            (
                "visibility_timestamp >= ? AND visibility_timestamp < ?",
                "visibility_timestamp, task_id",
            )
        } else {
            args.extend(args![min.task_id, max.task_id]);
            ("task_id >= ? AND task_id < ?", "task_id")
        };
        let limited = request.batch_size > 0;
        if limited {
            args.push(request.batch_size.into());
        }
        let sql = range_delete_sql(
            self.db.dialect(),
            table.name,
            &format!("{filter} AND {range}"),
            key,
            limited,
        );
        loop {
            let deleted = self
                .db
                .exec(&sql, args.clone())
                .await
                .map_err(|e| unavailable(&table.range_error, e))?;
            if !limited || deleted < i64::from(request.batch_size) {
                return Ok(());
            }
        }
    }

    pub(super) async fn put_dlq_task(
        &self,
        request: &PutReplicationTaskToDlqRequest,
    ) -> Result<()> {
        let inserted = self
            .db
            .exec(
                "INSERT INTO replication_tasks_dlq \
                 (source_cluster_name, shard_id, task_id, data, data_encoding) \
                 VALUES (?, ?, ?, ?, ?)",
                args![
                    &request.source_cluster_name,
                    request.shard_id,
                    request.task_id,
                    &request.task_info.data,
                    request.task_info.encoding_type.as_str()
                ],
            )
            .await;
        match inserted {
            // Tasks are immutable, so one stored by an earlier attempt is the same.
            Ok(_) | Err(DbError::Dup(_)) => Ok(()),
            Err(e) => Err(unavailable("Failed to create replication tasks. Error", e)),
        }
    }

    async fn select_dlq(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
        range: (i64, i64),
        limit: i32,
    ) -> Result<Vec<HistoryTask>, DbError> {
        select_immediate(
            &self.db,
            "replication_tasks_dlq",
            "source_cluster_name = ? AND shard_id = ?",
            args![&request.source_cluster_name, request.request.shard_id],
            range,
            limit,
        )
        .await
    }

    pub(super) async fn get_dlq_tasks(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<GetHistoryTasksResponse> {
        let range = immediate_range(&request.request)?;
        let batch_size = request.request.batch_size;
        let tasks = self
            .select_dlq(request, range, batch_size)
            .await
            .map_err(|e| unavailable("GetReplicationTasks operation failed. Select failed", e))?;
        Ok(immediate_page(tasks, range.1, batch_size))
    }

    pub(super) async fn is_dlq_empty(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<bool> {
        let min = request.request.inclusive_min_task_key.task_id;
        let tasks = self.select_dlq(request, (min, i64::MAX), 1).await?;
        Ok(tasks.is_empty())
    }

    pub(super) async fn delete_dlq_task(
        &self,
        request: &DeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        self.db
            .exec(
                "DELETE FROM replication_tasks_dlq \
                 WHERE source_cluster_name = ? AND shard_id = ? AND task_id = ?",
                args![
                    &request.source_cluster_name,
                    request.request.shard_id,
                    request.request.task_key.task_id
                ],
            )
            .await?;
        Ok(())
    }

    pub(super) async fn range_delete_dlq_tasks(
        &self,
        request: &RangeDeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        self.db
            .exec(
                "DELETE FROM replication_tasks_dlq WHERE source_cluster_name = ? \
                 AND shard_id = ? AND task_id >= ? AND task_id < ?",
                args![
                    &request.source_cluster_name,
                    request.request.shard_id,
                    request.request.inclusive_min_task_key.task_id,
                    request.request.exclusive_max_task_key.task_id
                ],
            )
            .await?;
        Ok(())
    }
}
