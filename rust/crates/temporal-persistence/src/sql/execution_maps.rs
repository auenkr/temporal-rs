//! The parts of mutable state kept one row per entry
//! (`go/common/persistence/sql/execution_state_map.go` and `execution_state_non_map.go`).

use std::collections::{BTreeMap, BTreeSet};

use super::db::{Db, DbError, Dialect, Tx, Value, args, placeholders, values};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::types::ChasmNode;
use crate::uuid_bytes;

const RUN_FILTER: &str = "shard_id = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?";

/// The key columns shared by `executions` and all tables here.
#[derive(Clone, Debug)]
pub(super) struct RunKey {
    pub shard_id: i32,
    pub namespace_id: Vec<u8>,
    pub workflow_id: String,
    pub run_id: Vec<u8>,
}

impl RunKey {
    pub fn new(shard_id: i32, namespace_id: &str, workflow_id: &str, run_id: &str) -> Result<Self> {
        Ok(Self {
            shard_id,
            namespace_id: uuid_bytes::parse(namespace_id)?,
            workflow_id: workflow_id.into(),
            run_id: uuid_bytes::parse(run_id)?,
        })
    }

    pub fn args(&self) -> Vec<Value> {
        args![
            self.shard_id,
            &self.namespace_id,
            &self.workflow_id,
            &self.run_id
        ]
    }
}

/// One table. The other fields are the names Go's error messages use.
#[derive(Clone, Copy)]
pub(super) struct MapTable {
    name: &'static str,
    key: &'static str,
    columns: &'static [&'static str],
    update_noun: &'static str,
    get_noun: &'static str,
    delete_noun: &'static str,
}

const BLOB_COLUMNS: &[&str] = &["data", "data_encoding"];

pub(super) const ACTIVITIES: MapTable = MapTable {
    name: "activity_info_maps",
    key: "schedule_id",
    columns: BLOB_COLUMNS,
    update_noun: "activity info",
    get_noun: "activity info",
    delete_noun: "activity info map",
};
pub(super) const TIMERS: MapTable = MapTable {
    name: "timer_info_maps",
    key: "timer_id",
    columns: BLOB_COLUMNS,
    update_noun: "timer info",
    get_noun: "timer info",
    delete_noun: "timer info map",
};
pub(super) const CHILD_EXECUTIONS: MapTable = MapTable {
    name: "child_execution_info_maps",
    key: "initiated_id",
    columns: BLOB_COLUMNS,
    update_noun: "child execution info",
    get_noun: "timer info",
    delete_noun: "timer info map",
};
pub(super) const REQUEST_CANCELS: MapTable = MapTable {
    name: "request_cancel_info_maps",
    key: "initiated_id",
    columns: BLOB_COLUMNS,
    update_noun: "request cancel info",
    get_noun: "request cancel info",
    delete_noun: "request cancel info map",
};
pub(super) const SIGNALS: MapTable = MapTable {
    name: "signal_info_maps",
    key: "initiated_id",
    columns: BLOB_COLUMNS,
    update_noun: "signal info",
    get_noun: "signal info",
    delete_noun: "signal info map",
};
const SIGNALS_REQUESTED: MapTable = MapTable {
    name: "signals_requested_sets",
    key: "signal_id",
    columns: &[],
    update_noun: "signals requested",
    get_noun: "signals requested",
    delete_noun: "signals requested set",
};
const CHASM_NODES: MapTable = MapTable {
    name: "chasm_node_maps",
    key: "chasm_path",
    columns: &["metadata", "metadata_encoding", "data", "data_encoding"],
    update_noun: "CHASM nodes",
    get_noun: "CHASM nodes",
    delete_noun: "CHASM node map",
};

impl MapTable {
    fn upsert_sql(&self, dialect: Dialect, rows: usize) -> String {
        let keys = format!("shard_id, namespace_id, workflow_id, run_id, {}", self.key);
        let columns: String = self.columns.iter().map(|c| format!(", {c}")).collect();
        let insert = format!(
            "INTO {} ({keys}{columns}) VALUES {}",
            self.name,
            values(rows, 5 + self.columns.len())
        );
        let set = |f: fn(&str) -> String| {
            self.columns
                .iter()
                .map(|c| f(c))
                .collect::<Vec<_>>()
                .join(", ")
        };
        match dialect {
            Dialect::Postgres if self.columns.is_empty() => {
                format!("INSERT {insert} ON CONFLICT ({keys}) DO NOTHING")
            }
            Dialect::Postgres => format!(
                "INSERT {insert} ON CONFLICT ({keys}) DO UPDATE SET {}",
                set(|c| format!("{c} = excluded.{c}"))
            ),
            // Assigning a key column to itself changes nothing and keeps the row.
            Dialect::MySql if self.columns.is_empty() => format!(
                "INSERT {insert} ON DUPLICATE KEY UPDATE {0} = VALUES({0})",
                self.key
            ),
            Dialect::MySql => format!(
                "INSERT {insert} ON DUPLICATE KEY UPDATE {}",
                set(|c| format!("{c} = VALUES({c})"))
            ),
            Dialect::Sqlite => format!("REPLACE {insert}"),
        }
    }

    /// `rows` holds the key and the column values of each entry.
    async fn write(
        &self,
        tx: &mut Tx<'_>,
        run: &RunKey,
        rows: Vec<Vec<Value>>,
        deletes: Vec<Value>,
    ) -> Result<()> {
        let failed = |query: &str, e: DbError| {
            PersistenceError::Unavailable(format!(
                "Failed to update {}. Failed to execute {query} query. Error: {e}",
                self.update_noun
            ))
        };
        if !rows.is_empty() {
            let sql = self.upsert_sql(tx.dialect(), rows.len());
            let mut args = Vec::new();
            for row in rows {
                args.extend(run.args());
                args.extend(row);
            }
            tx.exec(&sql, args).await.map_err(|e| failed("update", e))?;
        }
        if !deletes.is_empty() {
            let sql = format!(
                "DELETE FROM {} WHERE {RUN_FILTER} AND {} IN ({})",
                self.name,
                self.key,
                placeholders(deletes.len())
            );
            let mut args = run.args();
            args.extend(deletes);
            tx.exec(&sql, args).await.map_err(|e| failed("delete", e))?;
        }
        Ok(())
    }

    /// Go's `DeleteAllFrom...`, with the raw error.
    pub async fn delete_all(&self, tx: &mut Tx<'_>, run: &RunKey) -> Result<i64, DbError> {
        let sql = format!("DELETE FROM {} WHERE {RUN_FILTER}", self.name);
        tx.exec(&sql, run.args()).await
    }

    pub async fn clear(&self, tx: &mut Tx<'_>, run: &RunKey) -> Result<()> {
        self.delete_all(tx, run).await.map(|_| ()).map_err(|e| {
            PersistenceError::Unavailable(format!(
                "Failed to delete {}. Error: {e}",
                self.delete_noun
            ))
        })
    }

    fn get_error(&self, e: DbError) -> PersistenceError {
        PersistenceError::Unavailable(format!("Failed to get {}. Error: {e}", self.get_noun))
    }

    fn select_sql(&self) -> String {
        let columns: String = self.columns.iter().map(|c| format!(", {c}")).collect();
        format!(
            "SELECT {}{columns} FROM {} WHERE {RUN_FILTER}",
            self.key, self.name
        )
    }

    /// Reads a table with a blob per key. `key` reads the key column.
    pub async fn select<K: Ord>(
        &self,
        db: &Db,
        run: &RunKey,
        key: fn(&super::db::Row, usize) -> Result<K, DbError>,
    ) -> Result<BTreeMap<K, DataBlob>> {
        db.query(&self.select_sql(), run.args())
            .await
            .and_then(|rows| {
                rows.iter()
                    .map(|row| Ok((key(row, 0)?, row.blob(1)?)))
                    .collect()
            })
            .map_err(|e| self.get_error(e))
    }

    pub async fn update<K: Clone>(
        &self,
        tx: &mut Tx<'_>,
        run: &RunKey,
        upserts: &BTreeMap<K, DataBlob>,
        deletes: &BTreeSet<K>,
    ) -> Result<()>
    where
        Value: From<K>,
    {
        let rows = upserts
            .iter()
            .map(|(k, blob)| {
                // `Value::from` would resolve to the `K` bound for every argument here.
                vec![
                    Value::from(k.clone()),
                    Value::Bytes(blob.data.clone()),
                    Value::Str(blob.encoding_type.as_str().into()),
                ]
            })
            .collect();
        let deletes = deletes.iter().map(|k| Value::from(k.clone())).collect();
        self.write(tx, run, rows, deletes).await
    }
}

pub(super) async fn update_signals_requested(
    tx: &mut Tx<'_>,
    run: &RunKey,
    adds: &BTreeSet<String>,
    deletes: &BTreeSet<String>,
) -> Result<()> {
    let rows = adds.iter().map(|id| args![id]).collect();
    let deletes = deletes.iter().map(Value::from).collect();
    SIGNALS_REQUESTED.write(tx, run, rows, deletes).await
}

pub(super) async fn select_signals_requested(db: &Db, run: &RunKey) -> Result<Vec<String>> {
    db.query(&SIGNALS_REQUESTED.select_sql(), run.args())
        .await
        .and_then(|rows| rows.iter().map(|row| row.string(0)).collect())
        .map_err(|e| SIGNALS_REQUESTED.get_error(e))
}

pub(super) async fn update_chasm_nodes(
    tx: &mut Tx<'_>,
    run: &RunKey,
    upserts: &BTreeMap<String, ChasmNode>,
    deletes: &BTreeSet<String>,
) -> Result<()> {
    let rows = upserts
        .iter()
        .map(|(path, node)| {
            // Paths are bytes in the database.
            let mut row = args![
                path.as_bytes(),
                &node.metadata.data,
                node.metadata.encoding_type.as_str()
            ];
            match &node.data {
                Some(data) => row.extend(args![&data.data, data.encoding_type.as_str()]),
                None => row.extend([Value::NullBytes, "".into()]),
            }
            row
        })
        .collect();
    let deletes = deletes.iter().map(|p| p.as_bytes().into()).collect();
    CHASM_NODES.write(tx, run, rows, deletes).await
}

pub(super) async fn select_chasm_nodes(
    db: &Db,
    run: &RunKey,
) -> Result<BTreeMap<String, ChasmNode>> {
    db.query(&CHASM_NODES.select_sql(), run.args())
        .await
        .and_then(|rows| {
            rows.iter()
                .map(|row| {
                    let path = String::from_utf8(row.bytes(0)?)
                        .map_err(|e| DbError::Other(e.to_string()))?;
                    let data = match row.opt_bytes(3)? {
                        Some(_) => Some(row.blob(3)?),
                        None => None,
                    };
                    Ok((
                        path,
                        ChasmNode {
                            metadata: row.blob(1)?,
                            data,
                            cassandra_blob: None,
                        },
                    ))
                })
                .collect()
        })
        .map_err(|e| CHASM_NODES.get_error(e))
}

pub(super) async fn insert_buffered_events(
    tx: &mut Tx<'_>,
    run: &RunKey,
    batch: Option<&DataBlob>,
) -> Result<()> {
    let Some(batch) = batch else {
        return Ok(());
    };
    let mut args = run.args();
    args.extend(args![&batch.data, batch.encoding_type.as_str()]);
    tx.exec(
        "INSERT INTO buffered_events \
         (shard_id, namespace_id, workflow_id, run_id, data, data_encoding) \
         VALUES (?, ?, ?, ?, ?, ?)",
        args,
    )
    .await
    .map(|_| ())
    .map_err(|e| {
        PersistenceError::Unavailable(format!("updateBufferedEvents operation failed. Error: {e}"))
    })
}

pub(super) async fn select_buffered_events(db: &Db, run: &RunKey) -> Result<Vec<DataBlob>> {
    let sql =
        format!("SELECT data, data_encoding FROM buffered_events WHERE {RUN_FILTER} ORDER BY id");
    db.query(&sql, run.args())
        .await
        .and_then(|rows| rows.iter().map(|row| row.blob(0)).collect())
        .map_err(|e| {
            PersistenceError::Unavailable(format!(
                "getBufferedEvents operation failed. Select failed: {e}"
            ))
        })
}

pub(super) async fn clear_buffered_events(tx: &mut Tx<'_>, run: &RunKey) -> Result<()> {
    let sql = format!("DELETE FROM buffered_events WHERE {RUN_FILTER}");
    tx.exec(&sql, run.args()).await.map(|_| ()).map_err(|e| {
        PersistenceError::Unavailable(format!(
            "updateBufferedEvents delete operation failed. Error: {e}"
        ))
    })
}

pub(super) async fn clear_signals_requested(tx: &mut Tx<'_>, run: &RunKey) -> Result<()> {
    SIGNALS_REQUESTED.clear(tx, run).await
}

pub(super) async fn clear_chasm_nodes(tx: &mut Tx<'_>, run: &RunKey) -> Result<()> {
    CHASM_NODES.clear(tx, run).await
}

/// Deletes a run from every table, in Go's order.
pub(super) async fn delete_run(tx: &mut Tx<'_>, run: &RunKey) -> Result<()> {
    for (table, name) in [
        (CHILD_EXECUTIONS.name, "DeleteAllFromChildExecutionInfoMaps"),
        (ACTIVITIES.name, "DeleteAllFromActivityInfoMaps"),
        (REQUEST_CANCELS.name, "DeleteAllFromRequestCancelInfoMaps"),
        (SIGNALS.name, "DeleteAllFromSignalInfoMaps"),
        (TIMERS.name, "DeleteAllFromTimerInfoMaps"),
        (SIGNALS_REQUESTED.name, "DeleteAllFromSignalsRequestedSets"),
        (CHASM_NODES.name, "DeleteAllFromChasmNodeMaps"),
        ("buffered_events", "DeleteFromBufferedEvents"),
        ("executions", "DeleteFromExecutions"),
    ] {
        let result = tx
            .exec(
                &format!("DELETE FROM {table} WHERE {RUN_FILTER}"),
                run.args(),
            )
            .await;
        #[cfg(test)]
        let result = result.and_then(|rows| {
            if table == "executions"
                && super::reset_signal_tests::ABORT_DELETE
                    .try_with(|_| ())
                    .is_ok()
            {
                return Err(DbError::Other("interrupted after execution delete".into()));
            }
            Ok(rows)
        });
        result.map_err(|e| match e {
            DbError::Timeout(m) => PersistenceError::DeadlineExceeded(m),
            e => PersistenceError::Other(format!("failed to execute {name}: {e}")),
        })?;
    }
    Ok(())
}
