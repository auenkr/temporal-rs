//! `go/common/persistence/sql/execution.go`.
//!
//! Lock order of every write: shard (shared), current record, executions row, then the rest.

use std::sync::Arc;

use async_trait::async_trait;

use super::current_execution::{CurrentKey, CurrentRow, assert_run_id_mismatch};
use super::db::{Db, DbError, Tx, Value, args};
use super::execution_maps::{self as maps, RunKey};
use super::execution_tasks::insert_tasks;
use super::shard::read_lock_shard;
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::store::ExecutionStore;
use crate::types::*;
use crate::uuid_bytes;
use crate::wire::{self, WorkflowExecutionState, workflow_state};

pub struct SqlExecutionStore {
    pub(super) db: Arc<Db>,
}

impl SqlExecutionStore {
    pub fn new(db: Arc<Db>) -> Self {
        Self { db }
    }

    /// Go appends history before the transaction, so that a failed write leaves only garbage
    /// nodes, never missing ones.
    async fn append_all(&self, requests: &[AppendHistoryNodesRequest]) -> Result<()> {
        for request in requests {
            self.append_nodes(request).await?;
        }
        Ok(())
    }
}

/// Prefixes an error the way Go's `serviceerror.NewUnavailablef("...: %v", err)` does.
fn unavailable(prefix: &str) -> impl FnOnce(PersistenceError) -> PersistenceError + '_ {
    move |e| PersistenceError::Unavailable(format!("{prefix}: {e}"))
}

pub(super) fn decode_state(blob: &DataBlob) -> Result<WorkflowExecutionState> {
    if blob.encoding_type == crate::blob::EncodingType::Json {
        return crate::serialization::json::decode(&blob.data, false);
    }
    wire::decode(blob)
}

/// A row of `executions`. The run ID comes from the execution state, as in Go.
struct ExecutionRow<'a> {
    key: RunKey,
    next_event_id: i64,
    last_write_version: i64,
    info: &'a DataBlob,
    state: &'a DataBlob,
    db_record_version: i64,
}

impl ExecutionRow<'_> {
    fn values(&self) -> Vec<Value> {
        args![
            self.next_event_id,
            self.last_write_version,
            &self.info.data,
            self.info.encoding_type.as_str(),
            &self.state.data,
            self.state.encoding_type.as_str(),
            self.db_record_version
        ]
    }

    async fn insert(&self, tx: &mut Tx<'_>) -> Result<()> {
        let mut args = self.key.args();
        args.extend(self.values());
        let inserted = tx
            .exec(
                "INSERT INTO executions (shard_id, namespace_id, workflow_id, run_id, \
                 next_event_id, last_write_version, data, data_encoding, state, state_encoding, \
                 db_record_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                args,
            )
            .await;
        match inserted {
            Ok(1) => Ok(()),
            Ok(n) => Err(PersistenceError::NotFound(format!(
                "createExecution failed. Affected {n} rows updated instead of 1."
            ))),
            Err(DbError::Dup(_)) => Err(PersistenceError::WorkflowConditionFailed {
                msg: format!(
                    "Workflow execution already running. WorkflowId: {}",
                    self.key.workflow_id
                ),
                next_event_id: 0,
                db_record_version: 0,
            }),
            Err(e) => Err(PersistenceError::Unavailable(format!(
                "createExecution failed. Erorr: {e}"
            ))),
        }
    }

    /// Updates the row if nobody else did since it was read. A `db_record_version` of 0 comes
    /// from a caller that knows only the next event ID.
    async fn update(&self, tx: &mut Tx<'_>, condition: i64) -> Result<()> {
        // Keep the predecessor calculation in SQL at the signed boundary, as
        // Go does. Rust subtraction there panics in debug and wraps in release.
        let (check, expected) = match self.db_record_version {
            0 => ("next_event_id = ?", condition),
            i64::MIN => match tx.dialect() {
                super::db::Dialect::Postgres => {
                    ("db_record_version = CAST(? AS BIGINT) - 1", i64::MIN)
                }
                _ => ("db_record_version = ? - 1", i64::MIN),
            },
            version => ("db_record_version = ?", version - 1),
        };
        let mut args = self.values();
        args.extend(self.key.args());
        args.push(expected.into());
        let rows = tx
            .exec(
                &format!(
                    "UPDATE executions SET next_event_id = ?, last_write_version = ?, data = ?, \
                     data_encoding = ?, state = ?, state_encoding = ?, db_record_version = ? \
                     WHERE shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ? \
                     AND {check}"
                ),
                args,
            )
            .await
            .map_err(|e| {
                PersistenceError::Unavailable(format!("updateExecution failed. Erorr: {e}"))
            })?;
        if rows == 1 {
            return Ok(());
        }
        if rows == 0 {
            // Find out why.
            self.lock_and_check(tx, condition).await?;
        }
        Err(PersistenceError::NotFound(format!(
            "updateExecution failed. Affected {rows} rows updated instead of 1."
        )))
    }

    async fn lock_and_check(&self, tx: &mut Tx<'_>, condition: i64) -> Result<()> {
        let sql = format!(
            "SELECT db_record_version, next_event_id FROM executions \
             WHERE shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?{}",
            tx.dialect().for_update()
        );
        let row = tx
            .query_one(&sql, self.key.args())
            .await
            .and_then(|r| Ok((r.i64(0)?, r.i64(1)?)));
        let (version, next_event_id) = match row {
            Ok(row) => row,
            Err(DbError::NoRows) => {
                return Err(PersistenceError::ConditionFailed(format!(
                    "WriteLockExecutions failed. Unable to lock (shard, namespace, workflow, \
                     run) = ({},{},{},{}) which does not exist.",
                    self.key.shard_id,
                    uuid_bytes::to_string(&self.key.namespace_id),
                    self.key.workflow_id,
                    uuid_bytes::to_string(&self.key.run_id)
                )));
            }
            Err(e) => {
                return Err(PersistenceError::Unavailable(format!(
                    "lockNextEventID failed. Error: {e}"
                )));
            }
        };
        let msg = if self.db_record_version == 0 {
            if next_event_id == condition {
                return Ok(());
            }
            format!(
                "lockAndCheckExecution failed. Next_event_id was {next_event_id} when it should \
                 have been {condition}."
            )
        } else {
            let expected = self.db_record_version.wrapping_sub(1);
            if version == expected {
                return Ok(());
            }
            format!(
                "lockAndCheckExecution failed. DBRecordVersion expected: {expected}, actually \
                 {version}."
            )
        };
        Err(PersistenceError::WorkflowConditionFailed {
            msg,
            next_event_id,
            db_record_version: version,
        })
    }
}

/// Go returns these two as they are and wraps everything else.
fn update_error(op: &'static str) -> impl FnOnce(PersistenceError) -> PersistenceError {
    move |e| match e {
        PersistenceError::WorkflowConditionFailed { .. } | PersistenceError::ConditionFailed(_) => {
            e
        }
        e => PersistenceError::Unavailable(format!(
            "{op} failed. Failed to update executions row. Erorr: {e}"
        )),
    }
}

async fn apply_mutation(tx: &mut Tx<'_>, shard_id: i32, m: &WorkflowMutation) -> Result<()> {
    let state = decode_state(&m.execution_state)?;
    let key = RunKey::new(shard_id, &m.namespace_id, &m.workflow_id, &state.run_id)
        .map_err(|e| PersistenceError::Internal(format!("uuid parse failed. Error: {e}")))?;
    let row = ExecutionRow {
        key,
        next_event_id: m.next_event_id,
        last_write_version: m.last_write_version,
        info: &m.execution_info,
        state: &m.execution_state,
        db_record_version: m.db_record_version,
    };
    row.update(tx, m.condition)
        .await
        .map_err(update_error("applyWorkflowMutationTx"))?;
    insert_tasks(tx, shard_id, &m.tasks).await?;
    apply_mutation_maps(tx, &row.key, m)
        .await
        .map_err(unavailable("applyWorkflowMutationTx failed. Error"))
}

async fn apply_mutation_maps(tx: &mut Tx<'_>, run: &RunKey, m: &WorkflowMutation) -> Result<()> {
    maps::ACTIVITIES
        .update(tx, run, &m.upsert_activity_infos, &m.delete_activity_infos)
        .await?;
    maps::TIMERS
        .update(tx, run, &m.upsert_timer_infos, &m.delete_timer_infos)
        .await?;
    maps::CHILD_EXECUTIONS
        .update(
            tx,
            run,
            &m.upsert_child_execution_infos,
            &m.delete_child_execution_infos,
        )
        .await?;
    maps::REQUEST_CANCELS
        .update(
            tx,
            run,
            &m.upsert_request_cancel_infos,
            &m.delete_request_cancel_infos,
        )
        .await?;
    maps::SIGNALS
        .update(tx, run, &m.upsert_signal_infos, &m.delete_signal_infos)
        .await?;
    maps::update_signals_requested(
        tx,
        run,
        &m.upsert_signal_requested_ids,
        &m.delete_signal_requested_ids,
    )
    .await?;
    if m.clear_buffered_events {
        maps::clear_buffered_events(tx, run).await?;
    }
    maps::insert_buffered_events(tx, run, m.new_buffered_events.as_ref()).await?;
    maps::update_chasm_nodes(tx, run, &m.upsert_chasm_nodes, &m.delete_chasm_nodes).await
}

fn snapshot_row(shard_id: i32, s: &WorkflowSnapshot) -> Result<ExecutionRow<'_>> {
    let state = decode_state(&s.execution_state)?;
    Ok(ExecutionRow {
        key: RunKey::new(shard_id, &s.namespace_id, &s.workflow_id, &state.run_id)?,
        next_event_id: s.next_event_id,
        last_write_version: s.last_write_version,
        info: &s.execution_info,
        state: &s.execution_state,
        db_record_version: s.db_record_version,
    })
}

/// Replaces all of an existing run.
async fn apply_snapshot_as_reset(
    tx: &mut Tx<'_>,
    shard_id: i32,
    s: &WorkflowSnapshot,
) -> Result<()> {
    let row = snapshot_row(shard_id, s)?;
    row.update(tx, s.condition)
        .await
        .map_err(update_error("applyWorkflowSnapshotTxAsReset"))?;
    insert_tasks(tx, shard_id, &s.tasks).await?;
    write_snapshot_maps(tx, &row.key, s, true).await
}

async fn apply_snapshot_as_new(tx: &mut Tx<'_>, shard_id: i32, s: &WorkflowSnapshot) -> Result<()> {
    let row = snapshot_row(shard_id, s)?;
    row.insert(tx).await?;
    insert_tasks(tx, shard_id, &s.tasks).await?;
    write_snapshot_maps(tx, &row.key, s, false).await
}

/// Writes every map of a snapshot, clearing each one first when the run already exists.
async fn write_snapshot_maps(
    tx: &mut Tx<'_>,
    run: &RunKey,
    s: &WorkflowSnapshot,
    reset: bool,
) -> Result<()> {
    let op = if reset {
        "applyWorkflowSnapshotTxAsReset"
    } else {
        "applyWorkflowSnapshotTxAsNew"
    };
    let clear = |what: &str| format!("{op} failed. Failed to clear {what}. Error");
    let insert =
        |what: &str| format!("{op} failed. Failed to insert into {what} after clearing. Error");

    // Go's message for children names the activity map.
    macro_rules! map {
        ($table:expr, $items:expr, $cleared:literal, $inserted:literal) => {
            if reset {
                $table
                    .clear(tx, run)
                    .await
                    .map_err(unavailable(&clear($cleared)))?;
            }
            $table
                .update(tx, run, $items, &Default::default())
                .await
                .map_err(unavailable(&insert($inserted)))?;
        };
    }
    map!(
        maps::ACTIVITIES,
        &s.activity_infos,
        "activity info map",
        "activity info map"
    );
    map!(
        maps::TIMERS,
        &s.timer_infos,
        "timer info map",
        "timer info map"
    );
    map!(
        maps::CHILD_EXECUTIONS,
        &s.child_execution_infos,
        "child execution info map",
        "activity info map"
    );
    map!(
        maps::REQUEST_CANCELS,
        &s.request_cancel_infos,
        "request cancel info map",
        "request cancel info map"
    );
    map!(
        maps::SIGNALS,
        &s.signal_infos,
        "signal info map",
        "signal info map"
    );

    if reset {
        maps::clear_signals_requested(tx, run)
            .await
            .map_err(unavailable(&clear("signals requested set")))?;
    }
    maps::update_signals_requested(tx, run, &s.signal_requested_ids, &Default::default())
        .await
        .map_err(unavailable(&insert("signals requested set")))?;
    if reset {
        maps::clear_buffered_events(tx, run)
            .await
            .map_err(unavailable(&clear("buffered events")))?;
        maps::clear_chasm_nodes(tx, run)
            .await
            .map_err(unavailable(&clear("CHASM nodes")))?;
    }
    maps::update_chasm_nodes(tx, run, &s.chasm_nodes, &Default::default())
        .await
        .map_err(unavailable(&format!(
            "{op} failed. Failed to update CHASM nodes. Error"
        )))
}

async fn create_tx(tx: &mut Tx<'_>, request: &CreateWorkflowExecutionRequest) -> Result<()> {
    let new = &request.new_workflow_snapshot;
    let workflow_id = &new.workflow_id;
    let key = CurrentKey {
        shard_id: request.shard_id,
        namespace_id: uuid_bytes::parse(&new.namespace_id)?,
        workflow_id: workflow_id.clone(),
        archetype_id: request.archetype_id,
    };
    let state = decode_state(&new.execution_state)?;
    let row = CurrentRow {
        run_id: uuid_bytes::parse(&new.run_id)?,
        ..CurrentRow::new(&state, &new.execution_state, new.last_write_version)?
    };
    let current = key.lock_if_exists(tx).await?;

    let failed = "Workflow execution creation condition failed. workflow ID";
    let dialect = tx.dialect();
    let check_run_id = |current: &CurrentRow| {
        let run_id = current.run_id();
        if run_id == request.previous_run_id {
            return Ok(());
        }
        Err(current.conflict(
            dialect,
            format!(
                "{failed}: {workflow_id}, current run ID: {run_id}, request run ID: {}",
                request.previous_run_id
            ),
        ))
    };
    match request.mode {
        CreateWorkflowMode::BrandNew => {
            if let Some(current) = &current {
                check_run_id(current)?;
            }
            key.insert(tx, &row).await.map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "createOrUpdateCurrentExecution failed. Failed to insert into \
                     current_executions table. Error: {e}"
                ))
            })?;
        }
        CreateWorkflowMode::UpdateCurrent => {
            let Some(current) = &current else {
                return Err(PersistenceError::CurrentWorkflowConditionFailed(
                    Default::default(),
                ));
            };
            check_run_id(current)?;
            if current.last_write_version != request.previous_last_write_version {
                return Err(current.conflict(
                    dialect,
                    format!(
                        "{failed}: {workflow_id}, current last write version: {}, request last \
                     write version: {}",
                        current.last_write_version, request.previous_last_write_version
                    ),
                ));
            }
            if current.state != workflow_state::COMPLETED {
                return Err(current.conflict(
                    dialect,
                    format!(
                        "{failed}: {workflow_id}, current state: {}, request state: {}",
                        workflow_state::name(current.state),
                        workflow_state::name(workflow_state::COMPLETED)
                    ),
                ));
            }
            key.update(tx, &row).await.map_err(unavailable(
                "createOrUpdateCurrentExecution failed. Failed to reuse workflow ID. Error",
            ))?;
        }
        CreateWorkflowMode::BypassCurrent => {
            assert_run_id_mismatch(
                dialect,
                &uuid_bytes::parse(&state.run_id)?,
                current.as_ref(),
            )?;
        }
    }
    apply_snapshot_as_new(tx, request.shard_id, new).await
}

async fn update_tx(tx: &mut Tx<'_>, request: &UpdateWorkflowExecutionRequest) -> Result<()> {
    let update = &request.update_workflow_mutation;
    let new = request.new_workflow_snapshot.as_ref();
    let state = decode_state(&update.execution_state)?;
    let run_id = uuid_bytes::parse(&state.run_id)?;
    let key = CurrentKey {
        shard_id: request.shard_id,
        namespace_id: uuid_bytes::parse(&update.namespace_id)?,
        workflow_id: update.workflow_id.clone(),
        archetype_id: request.archetype_id,
    };
    match request.mode {
        UpdateWorkflowMode::IgnoreCurrent => {}
        UpdateWorkflowMode::BypassCurrent => key.assert_not_current(tx, &run_id).await?,
        UpdateWorkflowMode::UpdateCurrent => {
            let row = match new {
                Some(new) => {
                    if uuid_bytes::parse(&new.namespace_id)? != key.namespace_id {
                        return Err(PersistenceError::Unavailable(
                            "UpdateWorkflowExecution: cannot continue as new to another namespace"
                                .into(),
                        ));
                    }
                    CurrentRow::new(
                        &decode_state(&new.execution_state)?,
                        &new.execution_state,
                        new.last_write_version,
                    )?
                }
                None => {
                    CurrentRow::new(&state, &update.execution_state, update.last_write_version)?
                }
            };
            key.assert_and_update(tx, &row, &run_id).await?;
        }
    }
    apply_mutation(tx, request.shard_id, update).await?;
    if let Some(new) = new {
        apply_snapshot_as_new(tx, request.shard_id, new).await?;
    }
    Ok(())
}

// The winner stays current. Fence the shard and both execution rows before
// publishing any history, tasks or mutable state to a replacement owner.
async fn publish_reset_tx(
    tx: &mut Tx<'_>,
    request: &ConflictResolveWorkflowExecutionRequest,
) -> Result<()> {
    let invalid =
        || PersistenceError::InvalidPersistenceRequest("invalid atomic reset pair".into());
    let winner = request
        .current_workflow_mutation
        .as_ref()
        .ok_or_else(invalid)?;
    let base = &request.reset_workflow_snapshot;
    let state = decode_state(&winner.execution_state)?;
    let old = decode_state(&base.execution_state)?;
    if request.mode != ConflictResolveWorkflowMode::BypassCurrent
        || request.new_workflow_snapshot.is_some()
        || !request.new_workflow_new_events.is_empty()
        || request.current_workflow_new_events.len() != 1
        || request.reset_workflow_new_events.len() != 1
        || base.namespace_id != winner.namespace_id
        || base.workflow_id != winner.workflow_id
        || state.run_id != winner.run_id
        || old.run_id != base.run_id
        || old.run_id == state.run_id
        || state.state != workflow_state::RUNNING
        || old.state != workflow_state::COMPLETED
        || base.db_record_version <= 1
        || winner.db_record_version <= 1
    {
        return Err(invalid());
    }
    let key = CurrentKey {
        shard_id: request.shard_id,
        namespace_id: uuid_bytes::parse(&winner.namespace_id)?,
        workflow_id: winner.workflow_id.clone(),
        archetype_id: request.archetype_id,
    };
    let row = CurrentRow::new(&state, &winner.execution_state, winner.last_write_version)?;
    key.assert_and_update(tx, &row, &uuid_bytes::parse(&state.run_id)?)
        .await?;
    apply_mutation(tx, request.shard_id, winner).await?;
    for node in request
        .current_workflow_new_events
        .iter()
        .chain(&request.reset_workflow_new_events)
    {
        if node.shard_id != request.shard_id {
            return Err(invalid());
        }
        super::history::append_existing_tx(tx, node).await?;
    }
    apply_snapshot_as_reset(tx, request.shard_id, base).await
}

async fn conflict_resolve_tx(
    tx: &mut Tx<'_>,
    request: &ConflictResolveWorkflowExecutionRequest,
) -> Result<()> {
    let reset = &request.reset_workflow_snapshot;
    let current = request.current_workflow_mutation.as_ref();
    let new = request.new_workflow_snapshot.as_ref();
    let reset_state = decode_state(&reset.execution_state)?;
    let key = CurrentKey {
        shard_id: request.shard_id,
        namespace_id: uuid_bytes::parse(&reset.namespace_id)?,
        workflow_id: reset.workflow_id.clone(),
        archetype_id: request.archetype_id,
    };
    match request.mode {
        ConflictResolveWorkflowMode::BypassCurrent => {
            key.assert_not_current(tx, &uuid_bytes::parse(&reset_state.run_id)?)
                .await?;
        }
        ConflictResolveWorkflowMode::UpdateCurrent => {
            let row = match new {
                Some(new) => CurrentRow::new(
                    &decode_state(&new.execution_state)?,
                    &new.execution_state,
                    new.last_write_version,
                )?,
                None => CurrentRow::new(
                    &reset_state,
                    &reset.execution_state,
                    reset.last_write_version,
                )?,
            };
            let previous = match current {
                Some(current) => decode_state(&current.execution_state)?.run_id,
                None => reset_state.run_id,
            };
            key.assert_and_update(tx, &row, &uuid_bytes::parse(&previous)?)
                .await?;
        }
    }
    apply_snapshot_as_reset(tx, request.shard_id, reset).await?;
    if let Some(current) = current {
        apply_mutation(tx, request.shard_id, current).await?;
    }
    if let Some(new) = new {
        apply_snapshot_as_new(tx, request.shard_id, new).await?;
    }
    Ok(())
}

/// Go's `txExecuteShardLocked`.
macro_rules! shard_locked {
    ($self:expr, $op:literal, $request:expr, |$tx:ident| $body:expr) => {{
        let mut tx = $self.db.begin($op).await?;
        let result = async {
            read_lock_shard(&mut tx, $request.shard_id, $request.range_id).await?;
            let $tx = &mut tx;
            $body.await
        }
        .await;
        tx.finish($op, result).await
    }};
}

#[async_trait]
impl ExecutionStore for SqlExecutionStore {
    fn name(&self) -> &str {
        self.db.store_name()
    }

    async fn create_workflow_execution(
        &self,
        request: &CreateWorkflowExecutionRequest,
    ) -> Result<()> {
        self.append_all(&request.new_workflow_new_events).await?;
        shard_locked!(self, "CreateWorkflowExecution", request, |tx| create_tx(
            tx, request
        ))
    }

    async fn create_workflow_execution_guarded(
        &self,
        request: &CreateWorkflowExecutionRequest,
        check_owner: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        check_owner()?;
        let batches = &request.new_workflow_new_events;
        if !matches!(self.db.dialect(), super::db::Dialect::Postgres)
            || !batches.iter().any(|batch| batch.is_new_branch)
        {
            return self.create_workflow_execution(request).await;
        }
        // Keep the first node, tree metadata, current pointer and execution
        // under the same range lock until PostgreSQL finishes COMMIT.
        const OP: &str = "CreateWorkflowExecution";
        let mut tx = self.db.begin_new_branch(OP).await?;
        let result = async {
            read_lock_shard(&mut tx, request.shard_id, request.range_id).await?;
            for batch in batches {
                check_owner()?;
                super::history::append_in_tx(&mut tx, batch).await?;
            }
            check_owner()?;
            create_tx(&mut tx, request).await?;
            check_owner()
        }
        .await;
        tx.finish(OP, result).await
    }

    async fn update_workflow_execution(
        &self,
        request: &UpdateWorkflowExecutionRequest,
    ) -> Result<()> {
        self.append_all(&request.update_workflow_new_events).await?;
        self.append_all(&request.new_workflow_new_events).await?;
        shard_locked!(self, "UpdateWorkflowExecution", request, |tx| update_tx(
            tx, request
        ))
    }

    async fn update_workflow_execution_guarded(
        &self,
        request: &UpdateWorkflowExecutionRequest,
        check_owner: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        check_owner()?;
        // A guarded write can still be committing when CloseShard returns.
        // Hold the shared range lock through publication of both the history
        // and its mutable-state pointer so a successor sees a coherent prefix.
        // Continue-As-New publishes both histories and switches the current
        // run in this same transaction. Append the predecessor first.
        let batches = request
            .update_workflow_new_events
            .iter()
            .chain(&request.new_workflow_new_events);
        if (matches!(self.db.dialect(), super::db::Dialect::Postgres)
            || (matches!(self.db.dialect(), super::db::Dialect::MySql)
                && request.new_workflow_snapshot.is_some()))
            && (!request.update_workflow_new_events.is_empty()
                || !request.new_workflow_new_events.is_empty())
        {
            const OP: &str = "UpdateWorkflowExecution";
            let mut tx = self.db.begin(OP).await?;
            let result = async {
                read_lock_shard(&mut tx, request.shard_id, request.range_id).await?;
                for batch in batches {
                    check_owner()?;
                    super::history::append_in_tx(&mut tx, batch).await?;
                }
                check_owner()?;
                update_tx(&mut tx, request).await?;
                check_owner()
            }
            .await;
            return tx.finish(OP, result).await;
        }
        for batch in batches {
            self.append_nodes_checked(batch, Some(check_owner)).await?;
        }
        check_owner()?;
        shard_locked!(self, "UpdateWorkflowExecution", request, |tx| update_tx(
            tx, request
        ))
    }

    async fn conflict_resolve_workflow_execution(
        &self,
        request: &ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()> {
        self.append_all(&request.current_workflow_new_events)
            .await?;
        self.append_all(&request.reset_workflow_new_events).await?;
        self.append_all(&request.new_workflow_new_events).await?;
        shard_locked!(self, "ConflictResolveWorkflowExecution", request, |tx| {
            conflict_resolve_tx(tx, request)
        })
    }

    async fn publish_reset_signal(
        &self,
        request: &ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()> {
        shard_locked!(self, "PublishResetSignal", request, |tx| publish_reset_tx(
            tx, request
        ))
    }

    async fn set_workflow_execution(&self, request: &SetWorkflowExecutionRequest) -> Result<()> {
        shard_locked!(self, "SetWorkflowExecution", request, |tx| {
            apply_snapshot_as_reset(tx, request.shard_id, &request.set_workflow_snapshot)
        })
    }

    async fn delete_workflow_execution(&self, request: &WorkflowKeyRequest) -> Result<()> {
        const OP: &str = "DeleteWorkflowExecution";
        let run = run_key(request)?;
        let mut tx = self.db.begin(OP).await?;
        let result = maps::delete_run(&mut tx, &run).await;
        tx.finish(OP, result).await
    }

    /// Leaves the record alone if a newer run took it over.
    async fn delete_current_workflow_execution(&self, request: &WorkflowKeyRequest) -> Result<()> {
        let run_id = uuid_bytes::parse(&request.run_id)?;
        current_key(request)?.delete(&self.db, run_id).await
    }

    async fn get_current_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse> {
        let row = current_key(request)?
            .select(&self.db)
            .await
            .map_err(|e| match e {
                DbError::NoRows => PersistenceError::NotFound(e.to_string()),
                e => PersistenceError::Unavailable(format!(
                    "GetCurrentExecution operation failed. Error: {e}"
                )),
            })?;
        Ok(GetCurrentExecutionResponse {
            run_id: row.run_id(),
            execution_state: WorkflowExecutionState {
                create_request_id: row.create_request_id,
                state: row.state,
                status: row.status,
                ..Default::default()
            },
        })
    }

    async fn get_workflow_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse> {
        let run = run_key(request)?;
        let db = &*self.db;
        let mut state = db
            .query_one(
                "SELECT data, data_encoding, state, state_encoding, next_event_id, \
                 db_record_version FROM executions \
                 WHERE shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?",
                run.args(),
            )
            .await
            .and_then(|row| {
                Ok(WorkflowMutableState {
                    execution_info: row.blob(0)?,
                    execution_state: row.blob(2)?,
                    next_event_id: row.i64(4)?,
                    db_record_version: row.i64(5)?,
                    ..Default::default()
                })
            })
            .map_err(|e| match e {
                DbError::NoRows => PersistenceError::NotFound(format!(
                    "Workflow executionsRow not found.  WorkflowId: {}, RunId: {}",
                    request.workflow_id,
                    uuid_bytes::to_string(&run.run_id)
                )),
                e => PersistenceError::Unavailable(format!(
                    "GetWorkflowExecution: failed. Error: {e}"
                )),
            })?;

        let failed = |what: &str| format!("GetWorkflowExecution: failed to get {what}. Error");
        state.activity_infos = maps::ACTIVITIES
            .select(db, &run, |r, i| r.i64(i))
            .await
            .map_err(unavailable(&failed("activity info")))?;
        state.timer_infos = maps::TIMERS
            .select(db, &run, |r, i| r.string(i))
            .await
            .map_err(unavailable(&failed("timer info")))?;
        state.child_execution_infos = maps::CHILD_EXECUTIONS
            .select(db, &run, |r, i| r.i64(i))
            .await
            .map_err(unavailable(&failed("child executionsRow info")))?;
        state.request_cancel_infos = maps::REQUEST_CANCELS
            .select(db, &run, |r, i| r.i64(i))
            .await
            .map_err(unavailable(&failed("request cancel info")))?;
        state.signal_infos = maps::SIGNALS
            .select(db, &run, |r, i| r.i64(i))
            .await
            .map_err(unavailable(&failed("signal info")))?;
        state.buffered_events = maps::select_buffered_events(db, &run)
            .await
            .map_err(unavailable(&failed("buffered events")))?;
        state.chasm_nodes = maps::select_chasm_nodes(db, &run)
            .await
            .map_err(unavailable(&failed("CHASM nodes")))?;
        state.signal_requested_ids = maps::select_signals_requested(db, &run)
            .await
            .map_err(unavailable(&failed("signals requested")))?;
        Ok(GetWorkflowExecutionResponse {
            db_record_version: state.db_record_version,
            state,
        })
    }

    async fn list_concrete_executions(
        &self,
        _shard_id: i32,
        _request: &PageRequest,
    ) -> Result<ListConcreteExecutionsResponse> {
        Err(PersistenceError::Unimplemented(
            "ListConcreteExecutions is not implemented".into(),
        ))
    }

    async fn add_history_tasks(&self, request: &AddHistoryTasksRequest) -> Result<()> {
        self.add_tasks(request).await
    }

    async fn get_history_tasks(
        &self,
        request: &GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        self.get_tasks(request).await
    }

    async fn complete_history_task(&self, request: &CompleteHistoryTaskRequest) -> Result<()> {
        self.complete_task(request).await
    }

    async fn range_complete_history_tasks(
        &self,
        request: &RangeCompleteHistoryTasksRequest,
    ) -> Result<()> {
        self.range_complete_tasks(request).await
    }

    async fn put_replication_task_to_dlq(
        &self,
        request: &PutReplicationTaskToDlqRequest,
    ) -> Result<()> {
        self.put_dlq_task(request).await
    }

    async fn get_replication_tasks_from_dlq(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<GetHistoryTasksResponse> {
        self.get_dlq_tasks(request).await
    }

    async fn delete_replication_task_from_dlq(
        &self,
        request: &DeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        self.delete_dlq_task(request).await
    }

    async fn range_delete_replication_task_from_dlq(
        &self,
        request: &RangeDeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        self.range_delete_dlq_tasks(request).await
    }

    async fn is_replication_dlq_empty(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<bool> {
        self.is_dlq_empty(request).await
    }

    async fn append_history_nodes(&self, request: &AppendHistoryNodesRequest) -> Result<()> {
        self.append_nodes(request).await
    }

    async fn delete_history_nodes(&self, request: &DeleteHistoryNodesRequest) -> Result<()> {
        self.delete_nodes(request).await
    }

    async fn read_history_branch(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        self.read_branch(request).await
    }

    async fn fork_history_branch(&self, request: &ForkHistoryBranchRequest) -> Result<()> {
        self.fork_branch(request).await
    }

    async fn delete_history_branch(&self, request: &DeleteHistoryBranchRequest) -> Result<()> {
        self.delete_branch(request).await
    }

    async fn get_history_tree_containing_branch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
    ) -> Result<Vec<DataBlob>> {
        self.tree_containing_branch(shard_id, branch_token).await
    }

    async fn get_all_history_tree_branches(
        &self,
        request: &PageRequest,
    ) -> Result<GetAllHistoryTreeBranchesResponse> {
        self.all_tree_branches(request).await
    }
}

fn run_key(request: &WorkflowKeyRequest) -> Result<RunKey> {
    RunKey::new(
        request.shard_id,
        &request.namespace_id,
        &request.workflow_id,
        &request.run_id,
    )
}

fn current_key(request: &WorkflowKeyRequest) -> Result<CurrentKey> {
    Ok(CurrentKey {
        shard_id: request.shard_id,
        namespace_id: uuid_bytes::parse(&request.namespace_id)?,
        workflow_id: request.workflow_id.clone(),
        archetype_id: request.archetype_id,
    })
}
