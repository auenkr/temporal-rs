use super::*;

// The four original categories predate generic History task rows.
fn layout(c: Category) -> (String, &'static str) {
    let (kind, suffix, columns) = match c.id {
        1 => (2, 3, "transfer,transfer_encoding"),
        2 => (3, 4, "timer,timer_encoding"),
        3 => (4, 5, "replication,replication_encoding"),
        4 => (6, 6, "visibility_task_data,visibility_task_encoding"),
        id => (id, 8, "task_data,task_encoding"),
    };
    let ids = format!("{suffix}000-f000-f000-000000000000");
    (
        format!("{kind},10000000-{ids},'20000000-{ids}',30000000-{ids}"),
        columns,
    )
}
fn timestamp(c: Category, k: Key) -> CqlValue {
    CqlValue::Timestamp(CqlTimestamp(
        if c.category_type == CategoryType::Scheduled {
            k.fire_time.timestamp_millis()
        } else {
            946684800000
        },
    ))
}
fn filter(id: i32, c: Category, min: Key, max: Option<Key>) -> (String, Vec<CqlValue>) {
    let (ids, _) = layout(c);
    let mut sql = format!("shard_id=? AND (type,namespace_id,workflow_id,run_id)=({ids})");
    let mut args = vec![Int(id), timestamp(c, min)];
    match max {
        Some(end) if c.category_type == CategoryType::Scheduled => {
            sql.push_str(" AND visibility_ts>=? AND visibility_ts<?");
            args.push(timestamp(c, end));
        }
        Some(end) => {
            sql.push_str(" AND visibility_ts=? AND task_id>=? AND task_id<?");
            args.extend([BigInt(min.task_id), BigInt(end.task_id)]);
        }
        None => {
            sql.push_str(" AND visibility_ts=? AND task_id=?");
            args.push(BigInt(min.task_id));
        }
    }
    (sql, args)
}
impl Writes {
    pub(super) fn tasks(&mut self, id: i32, tasks: &HistoryTasks) {
        for (&c, list) in tasks {
            let (ids, columns) = layout(c);
            for task in list {
                let mut args = vec![Int(id), timestamp(c, task.key), BigInt(task.key.task_id)];
                args.extend(blob(&task.blob));
                self.push(
                    format!(
                        "INSERT INTO executions ({COLUMNS},{columns}) VALUES (?,{ids},?,?,?,?)"
                    ),
                    args,
                );
            }
        }
    }
}
impl Executions {
    pub(super) async fn read_tasks(
        &self,
        r: &GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        let c = r.task_category;
        let (_, columns) = layout(c);
        let (clause, args) = filter(
            r.shard_id,
            c,
            r.inclusive_min_task_key,
            Some(r.exclusive_max_task_key),
        );
        let (result, next_page_token) = self
            .page(
                format!("SELECT visibility_ts,task_id,{columns} FROM executions WHERE {clause}"),
                args,
                r.batch_size,
                &r.next_page_token,
            )
            .await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut tasks = vec![];
        for row in rows
            .rows::<(CqlTimestamp, i64, Vec<u8>, String)>()
            .map_err(unavailable)?
        {
            let (ts, id, data, encoding) = row.map_err(unavailable)?;
            let key = if c.category_type == CategoryType::Scheduled {
                Key::new(
                    time::Time::from_timestamp_millis(ts.0)
                        .ok_or_else(|| unavailable("invalid timestamp"))?,
                    id,
                )
            } else {
                Key::immediate(id)
            };
            tasks.push(HistoryTask {
                key,
                blob: DataBlob::from_row(data, &encoding),
            });
        }
        Ok(GetHistoryTasksResponse {
            tasks,
            next_page_token,
        })
    }
    pub(super) async fn delete_tasks(
        &self,
        id: i32,
        c: Category,
        min: Key,
        max: Option<Key>,
    ) -> Result<()> {
        let (clause, args) = filter(id, c, min, max);
        self.0
            .query_unpaged(format!("DELETE FROM executions WHERE {clause}"), args)
            .await
            .map_err(driver_error)?;
        Ok(())
    }
}
