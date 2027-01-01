//! Cassandra executions share one partition per shard. History nodes live in
//! separate partitions and are appended before the conditional execution batch.
use super::*;
use scylla::value::CqlTimestamp;
use std::collections::BTreeMap;
use temporal_persistence::error::CurrentWorkflowConditionFailed;
use temporal_persistence::manager::validate;
use temporal_persistence::serialization;
use temporal_persistence::store::ExecutionStore;
use temporal_persistence::tasks::{Category, CategoryType, Key};
use temporal_persistence::wire::{self, HistoryBranch, WorkflowExecutionState};

mod history;
mod mutable;
mod tasks;

pub(super) struct Executions(pub(super) Arc<Session>);

// A coordinator write timeout leaves the outcome uncertain. Keep it distinct
// from an unavailable replica set, as Go does for UpdateWorkflowExecution.
fn execution_write_error(error: scylla::errors::ExecutionError) -> PersistenceError {
    use scylla::errors::{DbError, ExecutionError, RequestAttemptError};
    match error {
        ExecutionError::LastAttemptError(RequestAttemptError::DbError(
            DbError::WriteTimeout { .. },
            reason,
        )) => PersistenceError::Timeout(reason),
        other => unavailable(other),
    }
}

const DLQ: &str = "shard_id=? AND type=5 AND namespace_id=10000000-6000-f000-f000-000000000000 AND workflow_id=? AND run_id=30000000-6000-f000-f000-000000000000 AND visibility_ts=946684800000";
const CURRENT: Uuid = Uuid::from_u128(0x30000000_0000_f000_f000_000000000001);
const KEY: &str = "shard_id=? AND type=1 AND namespace_id=? AND workflow_id=? AND run_id=? AND visibility_ts=946684800000 AND task_id=-10";
const COLUMNS: &str = "shard_id,type,namespace_id,workflow_id,run_id,visibility_ts,task_id";
const VALUES: &str = "?,1,?,?,?,946684800000,-10";

fn unsupported(op: &str) -> PersistenceError {
    PersistenceError::Unimplemented(format!("Cassandra {op}"))
}
fn workflow(id: ArchetypeId) -> Result<()> {
    if id != 0 && id != workflow_archetype_id() {
        return Err(unsupported("non-workflow archetype"));
    }
    Ok(())
}
fn uuid(id: &str) -> Result<CqlValue> {
    Ok(CqlValue::Uuid(namespace(id)?))
}
fn key(shard: i32, ns: &str, wf: &str, run: Uuid) -> Result<Vec<CqlValue>> {
    Ok(vec![
        Int(shard),
        uuid(ns)?,
        Text(wf.into()),
        CqlValue::Uuid(run),
    ])
}
fn blob(b: &DataBlob) -> [CqlValue; 2] {
    [Blob(b.data.clone()), Text(b.encoding_type.as_str().into())]
}
fn state(b: &DataBlob) -> Result<WorkflowExecutionState> {
    serialization::decode(b)
}
fn missing() -> PersistenceError {
    PersistenceError::NotFound("workflow execution not found".into())
}

#[derive(Default)]
struct Writes {
    batch: Batch,
    args: Vec<Vec<CqlValue>>,
    expected_current: Option<Uuid>,
    check_new: Option<Uuid>,
    expected_runs: BTreeMap<Uuid, (i64, i64)>,
}
impl Writes {
    fn push(&mut self, sql: impl Into<String>, values: Vec<CqlValue>) {
        self.batch.append_statement(Statement::new(sql.into()));
        self.args.push(values);
    }
    async fn commit(mut self, db: &Executions, shard_id: i32, range: i64) -> Result<()> {
        self.push(
            format!(
                "UPDATE executions SET range_id=? WHERE {} IF range_id=?",
                shard::KEY
            ),
            vec![BigInt(range), Int(shard_id), BigInt(range)],
        );
        let rows =
            db.0.batch(&self.batch, self.args)
                .await
                .map_err(execution_write_error)?
                .into_rows_result()
                .map_err(unavailable)?;
        let specs = rows.column_specs();
        let mut duplicate = None;
        let mut current = None;
        let mut conflict = None;
        for row in rows.rows::<Row>().map_err(unavailable)? {
            let row = row.map_err(unavailable)?;
            match row.columns.first() {
                Some(Some(CqlValue::Boolean(true))) => return Ok(()),
                Some(Some(CqlValue::Boolean(false))) => (),
                _ => return Err(unavailable("missing execution CAS flag")),
            }
            let fields = Fields::new(specs.iter().map(|s| s.name()), row);
            if fields.get("type") == Some(&Int(0)) && fields.number("range_id") != range {
                return Err(PersistenceError::ShardOwnershipLost {
                    shard_id,
                    msg: format!("shard {shard_id} lost range {range}"),
                });
            }
            let Some(CqlValue::Uuid(id)) = fields.get("run_id") else {
                continue;
            };
            if *id == CURRENT {
                if self.expected_current.map(CqlValue::Uuid).as_ref()
                    != fields.get("current_run_id")
                {
                    let s = fields.state().unwrap_or_default();
                    current = Some(PersistenceError::CurrentWorkflowConditionFailed(Box::new(
                        CurrentWorkflowConditionFailed {
                            msg: "current execution changed".into(),
                            run_id: s.run_id,
                            request_ids: s.request_ids,
                            first_execution_run_id: s.first_execution_run_id,
                            state: s.state,
                            status: s.status,
                            last_write_version: fields.number("workflow_last_write_version"),
                            start_time: s.start_time.as_ref().and_then(time::from_proto),
                        },
                    )));
                }
            } else if Some(*id) == self.check_new {
                duplicate = Some(PersistenceError::WorkflowRunAlreadyExists {
                    msg: "workflow run already exists".into(),
                    run_id: id.to_string(),
                    status: fields.state().unwrap_or_default().status,
                });
            } else if let Some(&(version, next)) = self.expected_runs.get(id) {
                let db_record_version = fields.number("db_record_version");
                let next_event_id = fields.number("next_event_id");
                if if version == 0 {
                    next != next_event_id
                } else {
                    version != db_record_version
                } {
                    conflict = Some(PersistenceError::WorkflowConditionFailed {
                        msg: "workflow version changed".into(),
                        db_record_version,
                        next_event_id,
                    });
                }
            }
        }
        Err(duplicate.or(current).or(conflict).unwrap_or_else(|| {
            PersistenceError::ConditionFailed("execution conditional batch rejected".into())
        }))
    }
}

impl Executions {
    async fn page(
        &self,
        query: String,
        args: Vec<CqlValue>,
        size: i32,
        token: &[u8],
    ) -> Result<(QueryResult, Vec<u8>)> {
        CassandraQueues::new(self.0.clone(), Schema::Classic)
            .page(query, args, size, token)
            .await
    }
    async fn append(&self, events: &[AppendHistoryNodesRequest]) -> Result<()> {
        for event in events {
            self.append_history_nodes(event).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl ExecutionStore for Executions {
    fn name(&self) -> &str {
        "cassandra"
    }
    fn supports_check_run_already_exists(&self) -> bool {
        true
    }
    async fn create_workflow_execution(&self, r: &CreateWorkflowExecutionRequest) -> Result<()> {
        self.create_workflow_execution_guarded(r, &|| Ok(())).await
    }
    async fn create_workflow_execution_guarded(
        &self,
        r: &CreateWorkflowExecutionRequest,
        check: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        workflow(r.archetype_id)?;
        let s = &r.new_workflow_snapshot;
        let mut writes = Writes::default();
        let run = namespace(&s.run_id)?;
        let k = key(r.shard_id, &s.namespace_id, &s.workflow_id, CURRENT)?;
        match r.mode {
            CreateWorkflowMode::BrandNew => {
                writes.current(k, run, &s.execution_state, s.last_write_version, None, None)?
            }
            CreateWorkflowMode::UpdateCurrent => writes.current(
                k,
                run,
                &s.execution_state,
                s.last_write_version,
                Some(namespace(&r.previous_run_id)?),
                Some(r.previous_last_write_version),
            )?,
            CreateWorkflowMode::BypassCurrent => (),
        }
        writes.insert(r.shard_id, s, r.check_run_already_exists)?;
        check()?;
        self.append(&r.new_workflow_new_events).await?;
        check()?;
        writes.commit(self, r.shard_id, r.range_id).await
    }
    async fn update_workflow_execution(&self, r: &UpdateWorkflowExecutionRequest) -> Result<()> {
        self.update_workflow_execution_guarded(r, &|| Ok(())).await
    }
    async fn update_workflow_execution_guarded(
        &self,
        r: &UpdateWorkflowExecutionRequest,
        check: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        workflow(r.archetype_id)?;
        let m = &r.update_workflow_mutation;
        let run = namespace(&m.run_id)?;
        let mut writes = Writes::default();
        let k = key(r.shard_id, &m.namespace_id, &m.workflow_id, CURRENT)?;
        if r.mode == UpdateWorkflowMode::BypassCurrent {
            match self.current_row(k.clone()).await {
                Ok(c) if c.run_id == m.run_id => {
                    return Err(PersistenceError::CurrentWorkflowConditionFailed(Box::new(
                        CurrentWorkflowConditionFailed {
                            msg: "cannot bypass current run".into(),
                            start_time: state(&m.execution_state)?
                                .start_time
                                .as_ref()
                                .and_then(time::from_proto),
                            ..Default::default()
                        },
                    )));
                }
                Ok(_) | Err(PersistenceError::NotFound(_)) => (),
                Err(e) => return Err(e),
            }
        }
        writes.mutate(r.shard_id, m, &self.0)?;
        if let Some(s) = &r.new_workflow_snapshot {
            if s.namespace_id != m.namespace_id || s.workflow_id != m.workflow_id {
                return Err(unsupported("cross-workflow continuation"));
            }
            if r.mode == UpdateWorkflowMode::UpdateCurrent {
                writes.current(
                    k,
                    namespace(&s.run_id)?,
                    &s.execution_state,
                    s.last_write_version,
                    Some(run),
                    None,
                )?;
            }
            writes.insert(r.shard_id, s, r.check_run_already_exists)?;
        } else if r.mode == UpdateWorkflowMode::UpdateCurrent {
            writes.current(
                k,
                run,
                &m.execution_state,
                m.last_write_version,
                Some(run),
                None,
            )?;
        }
        check()?;
        self.append(&r.update_workflow_new_events).await?;
        self.append(&r.new_workflow_new_events).await?;
        check()?;
        writes.commit(self, r.shard_id, r.range_id).await
    }
    async fn conflict_resolve_workflow_execution(
        &self,
        r: &ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()> {
        workflow(r.archetype_id)?;
        let s = &r.reset_workflow_snapshot;
        let k = key(r.shard_id, &s.namespace_id, &s.workflow_id, CURRENT)?;
        let mut writes = Writes::default();
        writes.replace(r.shard_id, s, &self.0)?;
        if let Some(m) = &r.current_workflow_mutation {
            if m.namespace_id != s.namespace_id
                || m.workflow_id != s.workflow_id
                || m.run_id == s.run_id
                || r.mode == ConflictResolveWorkflowMode::BypassCurrent
            {
                return Err(PersistenceError::InvalidPersistenceRequest(
                    "invalid current mutation for reset".into(),
                ));
            }
            writes.mutate(r.shard_id, m, &self.0)?;
        }
        if let Some(new) = &r.new_workflow_snapshot {
            if new.namespace_id != s.namespace_id || new.workflow_id != s.workflow_id {
                return Err(unsupported("cross-workflow reset"));
            }
            writes.insert(r.shard_id, new, false)?;
        }
        let target = r.new_workflow_snapshot.as_ref().unwrap_or(s);
        if r.mode == ConflictResolveWorkflowMode::UpdateCurrent {
            let old = r
                .current_workflow_mutation
                .as_ref()
                .map_or(&s.run_id, |m| &m.run_id);
            writes.current(
                k.clone(),
                namespace(&target.run_id)?,
                &target.execution_state,
                target.last_write_version,
                Some(namespace(old)?),
                None,
            )?;
        }
        self.append(&r.current_workflow_new_events).await?;
        self.append(&r.reset_workflow_new_events).await?;
        self.append(&r.new_workflow_new_events).await?;
        // Go checks bypass after history has been durably appended.
        if r.mode == ConflictResolveWorkflowMode::BypassCurrent {
            match self.current_row(k).await {
                Ok(c) if c.run_id == s.run_id => {
                    return Err(PersistenceError::CurrentWorkflowConditionFailed(Box::new(
                        CurrentWorkflowConditionFailed {
                            msg: "cannot bypass current run".into(),
                            ..Default::default()
                        },
                    )));
                }
                Ok(_) | Err(PersistenceError::NotFound(_)) => (),
                Err(e) => return Err(e),
            }
        }
        writes.commit(self, r.shard_id, r.range_id).await
    }
    async fn set_workflow_execution(&self, r: &SetWorkflowExecutionRequest) -> Result<()> {
        workflow(r.archetype_id)?;
        let mut writes = Writes::default();
        writes.replace(r.shard_id, &r.set_workflow_snapshot, &self.0)?;
        writes.commit(self, r.shard_id, r.range_id).await
    }
    async fn delete_workflow_execution(&self, r: &WorkflowKeyRequest) -> Result<()> {
        workflow(r.archetype_id)?;
        let run = namespace(&r.run_id)?;
        if run == CURRENT {
            return Err(PersistenceError::InvalidArgument(
                "reserved current record ID".into(),
            ));
        }
        self.0
            .query_unpaged(
                format!("DELETE FROM executions WHERE {KEY}"),
                key(r.shard_id, &r.namespace_id, &r.workflow_id, run)?,
            )
            .await
            .map_err(unavailable)?;
        Ok(())
    }
    async fn delete_current_workflow_execution(&self, r: &WorkflowKeyRequest) -> Result<()> {
        workflow(r.archetype_id)?;
        let mut k = key(r.shard_id, &r.namespace_id, &r.workflow_id, CURRENT)?;
        k.push(uuid(&r.run_id)?);
        self.0
            .query_unpaged(
                format!("DELETE FROM executions WHERE {KEY} IF current_run_id=?"),
                k,
            )
            .await
            .map_err(unavailable)?;
        Ok(())
    }
    async fn get_current_execution(
        &self,
        r: &WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse> {
        workflow(r.archetype_id)?;
        self.current_row(key(r.shard_id, &r.namespace_id, &r.workflow_id, CURRENT)?)
            .await
    }
    async fn get_workflow_execution(
        &self,
        r: &WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse> {
        workflow(r.archetype_id)?;
        self.get(r).await
    }
    async fn list_concrete_executions(
        &self,
        shard_id: i32,
        r: &PageRequest,
    ) -> Result<ListConcreteExecutionsResponse> {
        self.list(shard_id, r).await
    }
    async fn add_history_tasks(&self, r: &AddHistoryTasksRequest) -> Result<()> {
        let mut writes = Writes::default();
        writes.tasks(r.shard_id, &r.tasks);
        writes.commit(self, r.shard_id, r.range_id).await
    }
    async fn get_history_tasks(
        &self,
        r: &GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        self.read_tasks(r).await
    }
    async fn complete_history_task(&self, r: &CompleteHistoryTaskRequest) -> Result<()> {
        self.delete_tasks(r.shard_id, r.task_category, r.task_key, None)
            .await
    }
    async fn range_complete_history_tasks(
        &self,
        r: &RangeCompleteHistoryTasksRequest,
    ) -> Result<()> {
        self.delete_tasks(
            r.shard_id,
            r.task_category,
            r.inclusive_min_task_key,
            Some(r.exclusive_max_task_key),
        )
        .await
    }
    async fn put_replication_task_to_dlq(&self, r: &PutReplicationTaskToDlqRequest) -> Result<()> {
        self.0.query_unpaged("INSERT INTO executions (shard_id,type,namespace_id,workflow_id,run_id,visibility_ts,task_id,replication,replication_encoding) VALUES (?,5,10000000-6000-f000-f000-000000000000,?,30000000-6000-f000-f000-000000000000,946684800000,?,?,?)",
            (r.shard_id,&r.source_cluster_name,r.task_id,&r.task_info.data,r.task_info.encoding_type.as_str())).await.map_err(unavailable)?;
        Ok(())
    }
    async fn get_replication_tasks_from_dlq(
        &self,
        r: &GetReplicationTasksFromDlqRequest,
    ) -> Result<GetHistoryTasksResponse> {
        let q = &r.request;
        let args = vec![
            Int(q.shard_id),
            Text(r.source_cluster_name.clone()),
            BigInt(q.inclusive_min_task_key.task_id),
            BigInt(q.exclusive_max_task_key.task_id),
        ];
        let (result,next_page_token)=self.page(format!("SELECT task_id,replication,replication_encoding FROM executions WHERE {DLQ} AND task_id>=? AND task_id<?"),args,q.batch_size,&q.next_page_token).await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut tasks = Vec::new();
        for row in rows.rows::<(i64, Vec<u8>, String)>().map_err(unavailable)? {
            let (id, data, encoding) = row.map_err(unavailable)?;
            tasks.push(HistoryTask {
                key: Key::immediate(id),
                blob: DataBlob::from_row(data, &encoding),
            });
        }
        Ok(GetHistoryTasksResponse {
            tasks,
            next_page_token,
        })
    }
    async fn delete_replication_task_from_dlq(
        &self,
        r: &DeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        self.0
            .query_unpaged(
                format!("DELETE FROM executions WHERE {DLQ} AND task_id=?"),
                (
                    r.request.shard_id,
                    &r.source_cluster_name,
                    r.request.task_key.task_id,
                ),
            )
            .await
            .map_err(unavailable)?;
        Ok(())
    }
    async fn range_delete_replication_task_from_dlq(
        &self,
        r: &RangeDeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        let q = &r.request;
        self.0
            .query_unpaged(
                format!("DELETE FROM executions WHERE {DLQ} AND task_id>=? AND task_id<?"),
                (
                    q.shard_id,
                    &r.source_cluster_name,
                    q.inclusive_min_task_key.task_id,
                    q.exclusive_max_task_key.task_id,
                ),
            )
            .await
            .map_err(unavailable)?;
        Ok(())
    }
    async fn is_replication_dlq_empty(
        &self,
        r: &GetReplicationTasksFromDlqRequest,
    ) -> Result<bool> {
        // Go deliberately ignores the upper bound on this existence probe.
        let rows = self
            .0
            .query_unpaged(
                format!("SELECT task_id FROM executions WHERE {DLQ} AND task_id>=? LIMIT 1"),
                (
                    r.request.shard_id,
                    &r.source_cluster_name,
                    r.request.inclusive_min_task_key.task_id,
                ),
            )
            .await
            .map_err(unavailable)?
            .into_rows_result()
            .map_err(unavailable)?;
        Ok(rows.rows_num() == 0)
    }
    async fn append_history_nodes(&self, r: &AppendHistoryNodesRequest) -> Result<()> {
        self.append_node(r).await
    }
    async fn delete_history_nodes(&self, r: &DeleteHistoryNodesRequest) -> Result<()> {
        self.delete_node(r).await
    }
    async fn read_history_branch(
        &self,
        r: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        self.read_nodes(r).await
    }
    async fn fork_history_branch(&self, r: &ForkHistoryBranchRequest) -> Result<()> {
        self.fork(r).await
    }
    async fn delete_history_branch(&self, r: &DeleteHistoryBranchRequest) -> Result<()> {
        self.delete_branch(r).await
    }
    async fn get_history_tree_containing_branch(
        &self,
        _: i32,
        token: &[u8],
    ) -> Result<Vec<DataBlob>> {
        self.tree(token).await
    }
    async fn get_all_history_tree_branches(
        &self,
        r: &PageRequest,
    ) -> Result<GetAllHistoryTreeBranchesResponse> {
        self.trees(r).await
    }
}
use mutable::Fields;

#[cfg(test)]
mod tests {
    use super::*;
    use scylla::errors::{DbError, ExecutionError, RequestAttemptError, WriteType};
    use scylla::statement::Consistency;

    #[test]
    fn execution_cas_timeout_is_distinct_from_unavailable() {
        let classify = |error| {
            execution_write_error(ExecutionError::LastAttemptError(
                RequestAttemptError::DbError(error, "coordinator".into()),
            ))
        };
        let timeout = classify(DbError::WriteTimeout {
            consistency: Consistency::LocalSerial,
            received: 1,
            required: 2,
            write_type: WriteType::Cas,
        });
        assert!(matches!(timeout, PersistenceError::Timeout(msg) if msg == "coordinator"));
        let unavailable = classify(DbError::Unavailable {
            consistency: Consistency::LocalQuorum,
            alive: 1,
            required: 2,
        });
        assert!(matches!(unavailable, PersistenceError::Unavailable(_)));
    }
}
