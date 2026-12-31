//! The current record of a workflow ID: `current_executions` for workflows and
//! `current_chasm_executions` for every other archetype
//! (`go/common/persistence/sql/execution_util.go`).

use std::collections::HashMap;

use super::db::{Db, DbError, Dialect, Row, Tx, Value, args};
use crate::blob::DataBlob;
use crate::error::{CurrentWorkflowConditionFailed, PersistenceError, Result};
use crate::time::{self, Time};
use crate::types::*;
use crate::uuid_bytes;
use crate::wire::{self, RequestIdInfo, WorkflowExecutionState};

#[derive(Clone, Debug)]
pub(super) struct CurrentKey {
    pub shard_id: i32,
    pub namespace_id: Vec<u8>,
    pub workflow_id: String,
    pub archetype_id: ArchetypeId,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct CurrentRow {
    pub run_id: Vec<u8>,
    pub create_request_id: String,
    pub state: i32,
    pub status: i32,
    pub start_time: Option<Time>,
    pub last_write_version: i64,
    pub data: Vec<u8>,
    /// Kept as text: old rows have an empty encoding, which is not `Unspecified`.
    pub data_encoding: String,
}

impl CurrentRow {
    /// The record for a run whose state is `state`, stored as `blob`.
    pub fn new(
        state: &WorkflowExecutionState,
        blob: &DataBlob,
        last_write_version: i64,
    ) -> Result<Self> {
        Ok(Self {
            run_id: uuid_bytes::parse(&state.run_id)?,
            create_request_id: state.create_request_id.clone(),
            state: state.state,
            status: state.status,
            start_time: state
                .start_time
                .as_ref()
                .and_then(time::from_proto)
                .map(time::truncate_micros),
            last_write_version,
            data: blob.data.clone(),
            data_encoding: blob.encoding_type.as_str().into(),
        })
    }

    fn from_db(row: &Row) -> Result<Self, DbError> {
        Ok(Self {
            run_id: row.bytes(0)?,
            create_request_id: row.string(1)?,
            state: row.i32(2)?,
            status: row.i32(3)?,
            start_time: row.opt_time(4)?.map(time::truncate_micros),
            last_write_version: row.i64(5)?,
            data: row.bytes(6)?,
            data_encoding: row.string(7)?,
        })
    }

    pub fn run_id(&self) -> String {
        uuid_bytes::to_string(&self.run_id)
    }

    fn execution_state(&self) -> Result<WorkflowExecutionState> {
        if !self.data.is_empty() && !self.data_encoding.is_empty() {
            return super::execution::decode_state(&DataBlob::from_row(
                self.data.clone(),
                &self.data_encoding,
            ));
        }
        // Old rows have no serialized state.
        Ok(WorkflowExecutionState {
            create_request_id: self.create_request_id.clone(),
            run_id: self.run_id(),
            state: self.state,
            status: self.status,
            start_time: self.start_time.map(time::to_proto),
            request_ids: HashMap::from([(
                self.create_request_id.clone(),
                RequestIdInfo {
                    event_type: wire::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                    event_id: 1,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        })
    }

    /// The error that tells the caller which run is current.
    pub fn conflict(&self, dialect: Dialect, msg: String) -> PersistenceError {
        let mut state = match self.execution_state() {
            Ok(state) => state,
            Err(e) => return e,
        };
        // Go WorkflowExecutionStateFromBlob fills a missing start request from
        // the blob itself. Never replace an explicit entry or rewrite the row.
        if matches!(dialect, Dialect::MySql | Dialect::Postgres)
            && !state.create_request_id.is_empty()
        {
            state
                .request_ids
                .entry(state.create_request_id.clone())
                .or_insert_with(|| RequestIdInfo {
                    event_type: wire::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                    event_id: 1,
                    ..Default::default()
                });
        }
        PersistenceError::CurrentWorkflowConditionFailed(Box::new(CurrentWorkflowConditionFailed {
            msg,
            request_ids: state.request_ids,
            run_id: self.run_id(),
            first_execution_run_id: state.first_execution_run_id,
            state: self.state,
            status: self.status,
            last_write_version: self.last_write_version,
            start_time: self.start_time,
        }))
    }

    /// The values of `SET_COLUMNS`.
    fn args(&self) -> Vec<Value> {
        let mut args = args![
            &self.run_id,
            &self.create_request_id,
            self.state,
            self.status
        ];
        args.push(Value::opt_time(self.start_time));
        args.extend(args![
            self.last_write_version,
            &self.data,
            &self.data_encoding
        ]);
        args
    }
}

const SET_COLUMNS: [&str; 8] = [
    "run_id",
    "create_request_id",
    "state",
    "status",
    "start_time",
    "last_write_version",
    "data",
    "data_encoding",
];

struct Table {
    name: &'static str,
    id: &'static str,
    filter: &'static str,
}

impl CurrentKey {
    fn table(&self) -> Result<Table, DbError> {
        if self.archetype_id == UNSPECIFIED_ARCHETYPE_ID {
            return Err(DbError::Other("ArchetypeID not specified".into()));
        }
        Ok(if self.archetype_id == workflow_archetype_id() {
            Table {
                name: "current_executions",
                id: "workflow_id",
                filter: "shard_id = ? AND namespace_id = ? AND workflow_id = ?",
            }
        } else {
            Table {
                name: "current_chasm_executions",
                id: "business_id",
                filter: "shard_id = ? AND namespace_id = ? AND business_id = ? \
                         AND archetype_id = ?",
            }
        })
    }

    fn args(&self) -> Vec<Value> {
        let mut args = args![self.shard_id, &self.namespace_id, &self.workflow_id];
        if self.archetype_id != workflow_archetype_id() {
            args.push(self.archetype_id.into());
        }
        args
    }

    fn select_sql(&self) -> Result<String, DbError> {
        let table = self.table()?;
        Ok(format!(
            "SELECT {} FROM {} WHERE {}",
            SET_COLUMNS.join(", "),
            table.name,
            table.filter
        ))
    }

    pub async fn select(&self, db: &Db) -> Result<CurrentRow, DbError> {
        CurrentRow::from_db(&db.query_one(&self.select_sql()?, self.args()).await?)
    }

    async fn lock(&self, tx: &mut Tx<'_>) -> Result<CurrentRow, DbError> {
        let sql = self.select_sql()? + tx.dialect().for_update();
        CurrentRow::from_db(&tx.query_one(&sql, self.args()).await?)
    }

    /// Locks the current record and the execution it points to. `last_write_version` is that of
    /// the execution.
    async fn lock_with_execution(&self, tx: &mut Tx<'_>) -> Result<Vec<CurrentRow>, DbError> {
        let Table { name, id, filter } = self.table()?;
        let columns = "ce.run_id, ce.create_request_id, ce.state, ce.status, ce.start_time, \
                       e.last_write_version, ce.data, ce.data_encoding";
        let join = format!(
            "INNER JOIN executions e ON e.shard_id = ce.shard_id \
             AND e.namespace_id = ce.namespace_id AND e.workflow_id = ce.{id} \
             AND e.run_id = ce.run_id"
        );
        let sql = match tx.dialect() {
            // Locking the current row first keeps the lock order fixed, whatever the plan.
            Dialect::Postgres => format!(
                "SELECT {columns} FROM (SELECT shard_id, namespace_id, {id}, run_id, \
                 create_request_id, state, status, start_time, data, data_encoding \
                 FROM {name} WHERE {filter} FOR UPDATE) ce {join} FOR UPDATE OF e"
            ),
            dialect => {
                let filter = filter
                    .split(" AND ")
                    .map(|f| format!("ce.{f}"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                format!(
                    "SELECT {columns} FROM {name} ce {join} WHERE {filter}{}",
                    dialect.for_update()
                )
            }
        };
        tx.query(&sql, self.args())
            .await?
            .iter()
            .map(CurrentRow::from_db)
            .collect()
    }

    /// Go's `lockCurrentExecutionIfExists`.
    pub async fn lock_if_exists(&self, tx: &mut Tx<'_>) -> Result<Option<CurrentRow>> {
        let place = format!(
            "(shard,namespace,workflow) = ({}, {}, {})",
            self.shard_id,
            uuid_bytes::to_string(&self.namespace_id),
            self.workflow_id
        );
        let mut rows = self.lock_with_execution(tx).await.map_err(|e| {
            PersistenceError::Unavailable(format!(
                "lockCurrentExecutionIfExists failed. Failed to get current_executions row for \
                 {place}. Error: {e}"
            ))
        })?;
        if rows.len() > 1 {
            return Err(PersistenceError::Unavailable(format!(
                "lockCurrentExecutionIfExists failed. Multiple current_executions rows for \
                 {place}."
            )));
        }
        Ok(rows.pop())
    }

    pub async fn insert(&self, tx: &mut Tx<'_>, row: &CurrentRow) -> Result<(), DbError> {
        let table = self.table()?;
        let archetype = if table.id == "business_id" {
            ("archetype_id, ", "?, ")
        } else {
            ("", "")
        };
        let sql = format!(
            "INSERT INTO {} (shard_id, namespace_id, {}, {}{}) \
             VALUES (?, ?, ?, {}?, ?, ?, ?, ?, ?, ?, ?)",
            table.name,
            table.id,
            archetype.0,
            SET_COLUMNS.join(", "),
            archetype.1
        );
        let mut args = self.args();
        args.extend(row.args());
        tx.exec(&sql, args).await.map(|_| ())
    }

    /// Go's `updateCurrentExecution`.
    pub async fn update(&self, tx: &mut Tx<'_>, row: &CurrentRow) -> Result<()> {
        let updated = async {
            let table = self.table()?;
            let sql = format!(
                "UPDATE {} SET {} WHERE {}",
                table.name,
                SET_COLUMNS.map(|c| format!("{c} = ?")).join(", "),
                table.filter
            );
            let mut args = row.args();
            args.extend(self.args());
            tx.exec(&sql, args).await
        }
        .await;
        match updated {
            Ok(1) => Ok(()),
            Ok(n) => Err(PersistenceError::Unavailable(format!(
                "updateCurrentExecution failed. {n} rows of current_executions updated instead \
                 of 1."
            ))),
            Err(e) => Err(PersistenceError::Unavailable(format!(
                "updateCurrentExecution failed. Error: {e}"
            ))),
        }
    }

    /// Deletes the record if it still points to the run.
    pub async fn delete(&self, db: &Db, run_id: Vec<u8>) -> Result<()> {
        // DeleteCurrentWorkflowExecution propagates the plugin validation error directly.
        let table = self
            .table()
            .map_err(|e| PersistenceError::Internal(e.to_string()))?;
        let sql = format!(
            "DELETE FROM {} WHERE {} AND run_id = ?",
            table.name, table.filter
        );
        let mut args = self.args();
        args.push(run_id.into());
        db.exec(&sql, args).await?;
        Ok(())
    }

    /// Go's `assertNotCurrentExecution`. A missing record is fine.
    pub async fn assert_not_current(&self, tx: &mut Tx<'_>, run_id: &[u8]) -> Result<()> {
        match self.lock(tx).await {
            Ok(row) => assert_run_id_mismatch(tx.dialect(), run_id, Some(&row)),
            Err(DbError::NoRows) => Ok(()),
            Err(e) => Err(load_error(e)),
        }
    }

    /// Go's `assertRunIDAndUpdateCurrentExecution`.
    pub async fn assert_and_update(
        &self,
        tx: &mut Tx<'_>,
        row: &CurrentRow,
        previous_run_id: &[u8],
    ) -> Result<()> {
        let current = self.lock(tx).await.map_err(load_error)?;
        if current.run_id != previous_run_id {
            let msg = format!(
                "assertRunIDAndUpdateCurrentExecution failed. current run ID: {}, request run \
                 ID: {}",
                current.run_id(),
                uuid_bytes::to_string(previous_run_id)
            );
            return Err(current.conflict(tx.dialect(), msg));
        }
        // Most updates do not change the record. The lock above is held either way.
        if current == *row {
            return Ok(());
        }
        self.update(tx, row).await
    }
}

fn load_error(e: DbError) -> PersistenceError {
    PersistenceError::Unavailable(format!(
        "assertCurrentExecution failed. Unable to load current record. Error: {e}"
    ))
}

/// Go's `assertRunIDMismatch`: a zombie run must not be the current one.
pub(super) fn assert_run_id_mismatch(
    dialect: Dialect,
    run_id: &[u8],
    current: Option<&CurrentRow>,
) -> Result<()> {
    match current {
        Some(row) if row.run_id == run_id => Err(row.conflict(
            dialect,
            format!(
                "assertRunIDMismatch failed. request run ID: {}, current run ID: {}",
                uuid_bytes::to_string(run_id),
                row.run_id()
            ),
        )),
        _ => Ok(()),
    }
}
