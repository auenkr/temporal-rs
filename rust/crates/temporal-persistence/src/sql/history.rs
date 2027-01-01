//! `go/common/persistence/sql/history_store.go`.
//!
//! `history_node.txn_id` holds the negated transaction ID, so that ascending order puts the latest
//! write of a node first.

use super::db::{Db, DbError, Dialect, Tx, Value, args};
use super::execution::SqlExecutionStore;
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::token::{HistoryNodeToken, HistoryTreeBranchToken, decode_json, encode_json};
use crate::types::*;
use crate::uuid_bytes;
use crate::wire::{self, HistoryBranch};

/// The transaction IDs that sort before and after all others once negated.
const MIN_TXN_ID: i64 = i64::MAX;
const MAX_TXN_ID: i64 = i64::MIN + 1;

fn upsert_node_sql(dialect: Dialect) -> String {
    let insert = "INTO history_node (shard_id, tree_id, branch_id, node_id, prev_txn_id, txn_id, \
                  data, data_encoding) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    match dialect {
        Dialect::Postgres => format!(
            "INSERT {insert} ON CONFLICT (shard_id, tree_id, branch_id, node_id, txn_id) \
             DO UPDATE SET prev_txn_id = excluded.prev_txn_id, data = excluded.data, \
             data_encoding = excluded.data_encoding"
        ),
        Dialect::MySql => format!(
            "INSERT {insert} ON DUPLICATE KEY UPDATE prev_txn_id = VALUES(prev_txn_id), \
             data = VALUES(data), data_encoding = VALUES(data_encoding)"
        ),
        Dialect::Sqlite => format!("REPLACE {insert}"),
    }
}

fn upsert_tree_sql(dialect: Dialect) -> String {
    let insert = "INTO history_tree (shard_id, tree_id, branch_id, data, data_encoding) \
                  VALUES (?, ?, ?, ?, ?)";
    match dialect {
        Dialect::Postgres => format!(
            "INSERT {insert} ON CONFLICT (shard_id, tree_id, branch_id) \
             DO UPDATE SET data = excluded.data, data_encoding = excluded.data_encoding"
        ),
        Dialect::MySql => format!(
            "INSERT {insert} ON DUPLICATE KEY UPDATE \
             data = VALUES(data), data_encoding = VALUES(data_encoding)"
        ),
        Dialect::Sqlite => format!("REPLACE {insert}"),
    }
}

fn append_error(e: DbError) -> PersistenceError {
    match e {
        DbError::Timeout(m) => PersistenceError::AppendHistoryTimeout(m),
        e => PersistenceError::Unavailable(format!("AppendHistoryNodes: {e}")),
    }
}

/// MySQL reports two rows when an upsert replaced one.
fn check_upserted(rows: i64, what: &str) -> Result<()> {
    if rows == 1 || rows == 2 {
        return Ok(());
    }
    Err(PersistenceError::Other(format!(
        "expected 1 or 2 {what}, got {rows}"
    )))
}

fn parse_branch_token(token: &[u8]) -> Result<HistoryBranch> {
    wire::decode(&DataBlob::proto3(token))
}

async fn insert_new_branch(
    tx: &mut Tx<'_>,
    node_args: Vec<Value>,
    tree_args: Vec<Value>,
) -> Result<()> {
    let dialect = tx.dialect();
    let rows = tx.exec(&upsert_node_sql(dialect), node_args).await?;
    check_upserted(rows, "row to be affected for node table")?;
    let rows = tx
        .exec(&upsert_tree_sql(dialect), tree_args)
        .await
        .map_err(append_error)?;
    check_upserted(
        rows,
        "rows to be affected for tree table as we allow upserts",
    )
}

/// The query and arguments that read one page of `history_node`.
///
/// `cursor` is the last (node ID, transaction ID) already returned.
fn read_nodes_query(
    dialect: Dialect,
    request: &ReadHistoryBranchRequest,
    tree_id: Vec<u8>,
    branch_id: Vec<u8>,
    cursor: &HistoryNodeToken,
) -> (String, Vec<Value>) {
    // Go ignores the reverse flag for metadata only as far as the columns go, but binds the
    // arguments in the reverse order; no caller asks for both. Here the flag always holds.
    let columns = if request.metadata_only {
        "node_id, prev_txn_id, txn_id"
    } else {
        "node_id, prev_txn_id, txn_id, data, data_encoding"
    };
    let node = cursor.last_node_id;
    let txn = cursor.last_txn_id.wrapping_neg();
    let mut args = args![request.shard_id, tree_id, branch_id];
    let (filter, order) = match (request.reverse_order, dialect) {
        (false, Dialect::Postgres) => {
            args.extend(args![node, txn, request.max_node_id]);
            (
                "(node_id, txn_id) > (?, ?) AND node_id < ?",
                "shard_id, tree_id, branch_id, node_id, txn_id",
            )
        }
        (false, _) => {
            args.extend(args![node, txn, node, request.max_node_id]);
            (
                "((node_id = ? AND txn_id > ?) OR node_id > ?) AND node_id < ?",
                "shard_id, tree_id, branch_id, node_id, txn_id",
            )
        }
        (true, Dialect::Postgres) => {
            args.extend(args![request.min_node_id, node, txn]);
            (
                "node_id >= ? AND (node_id, txn_id) < (?, ?)",
                "shard_id, tree_id, branch_id DESC, node_id DESC, txn_id DESC",
            )
        }
        (true, _) => {
            args.extend(args![request.min_node_id, node, txn, node]);
            (
                "node_id >= ? AND ((node_id = ? AND txn_id < ?) OR node_id < ?)",
                "shard_id, tree_id, branch_id DESC, node_id DESC, txn_id DESC",
            )
        }
    };
    args.push(request.page_size.into());
    let sql = format!(
        "SELECT {columns} FROM history_node \
         WHERE shard_id = ? AND tree_id = ? AND branch_id = ? AND {filter} \
         ORDER BY {order} LIMIT ?"
    );
    (sql, args)
}

async fn read_nodes(
    db: &Db,
    sql: &str,
    args: Vec<Value>,
    metadata_only: bool,
) -> Result<Vec<HistoryNode>, DbError> {
    db.query(sql, args)
        .await?
        .iter()
        .map(|row| {
            Ok(HistoryNode {
                node_id: row.i64(0)?,
                prev_transaction_id: row.i64(1)?,
                transaction_id: row.i64(2)?.wrapping_neg(),
                events: if metadata_only {
                    DataBlob::default()
                } else {
                    row.blob(3)?
                },
            })
        })
        .collect()
}

fn node_values(request: &AppendHistoryNodesRequest) -> Result<(Vec<u8>, Vec<u8>, Vec<Value>)> {
    let tree_id = uuid_bytes::parse(&request.branch_info.tree_id)?;
    let branch_id = uuid_bytes::parse(&request.branch_info.branch_id)?;
    let node = &request.node;
    let node_args = args![
        request.shard_id,
        &tree_id,
        &branch_id,
        node.node_id,
        node.prev_transaction_id,
        node.transaction_id.wrapping_neg(),
        &node.events.data,
        node.events.encoding_type.as_str()
    ];

    Ok((tree_id, branch_id, node_args))
}

pub(super) async fn append_existing_tx(
    tx: &mut Tx<'_>,
    request: &AppendHistoryNodesRequest,
) -> Result<()> {
    if request.is_new_branch {
        return Err(PersistenceError::InvalidPersistenceRequest(
            "reset needs an existing history branch".into(),
        ));
    }
    let (_, _, node_args) = node_values(request)?;
    let sql = upsert_node_sql(tx.dialect());
    tx.exec(&sql, node_args).await.map_err(append_error)?;
    Ok(())
}

fn tree_values(
    request: &AppendHistoryNodesRequest,
    tree_id: Vec<u8>,
    branch_id: Vec<u8>,
) -> Result<Vec<Value>> {
    let Some(tree_info) = &request.tree_info else {
        return Err(PersistenceError::InvalidPersistenceRequest(
            "AppendHistoryNodes: a new branch needs its tree info".into(),
        ));
    };
    Ok(args![
        request.shard_id,
        tree_id,
        branch_id,
        &tree_info.data,
        tree_info.encoding_type.as_str()
    ])
}

pub(super) async fn append_in_tx(tx: &mut Tx<'_>, batch: &AppendHistoryNodesRequest) -> Result<()> {
    let (tree, branch, args) = node_values(batch)?;
    if batch.is_new_branch {
        return insert_new_branch(tx, args, tree_values(batch, tree, branch)?).await;
    }
    let sql = upsert_node_sql(tx.dialect());
    existing_node_result(tx.exec(&sql, args).await)
}

fn existing_node_result(write: std::result::Result<i64, DbError>) -> Result<()> {
    match write {
        Ok(_) => Ok(()),
        Err(e @ DbError::Dup(_)) => Err(PersistenceError::ConditionFailed(format!(
            "AppendHistoryNodes: row already exist: {e}"
        ))),
        Err(e) => Err(append_error(e)),
    }
}

impl SqlExecutionStore {
    pub(super) async fn append_nodes(&self, request: &AppendHistoryNodesRequest) -> Result<()> {
        self.append_nodes_checked(request, None).await
    }

    pub(super) async fn append_nodes_checked(
        &self,
        request: &AppendHistoryNodesRequest,
        check_owner: Option<&(dyn Fn() -> Result<()> + Sync)>,
    ) -> Result<()> {
        const OP: &str = "AppendHistoryNodes";
        let (tree_id, branch_id, node_args) = node_values(request)?;
        if !request.is_new_branch {
            // Autocommit cannot retract a statement that was already running
            // when CloseShard invalidated the owner.
            let sql = upsert_node_sql(self.db.dialect());
            if let Some(check) = check_owner {
                let mut tx = self.db.begin(OP).await?;
                let written = existing_node_result(tx.exec(&sql, node_args).await);
                return tx.finish(OP, written.and_then(|_| check())).await;
            }
            return existing_node_result(self.db.exec(&sql, node_args).await);
        }

        let tree_args = tree_values(request, tree_id, branch_id)?;
        let mut tx = self.db.begin_new_branch(OP).await?;
        let result = insert_new_branch(&mut tx, node_args, tree_args).await;
        let checked = result.and_then(|_| check_owner.map_or(Ok(()), |check| check()));
        tx.finish(OP, checked).await
    }

    pub(super) async fn delete_nodes(&self, request: &DeleteHistoryNodesRequest) -> Result<()> {
        if request.node_id < request.branch_info.begin_node_id() {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "cannot append to ancestors' nodes".into(),
            ));
        }
        self.db
            .exec(
                "DELETE FROM history_node WHERE shard_id = ? AND tree_id = ? AND branch_id = ? \
                 AND node_id = ? AND txn_id = ?",
                args![
                    request.shard_id,
                    uuid_bytes::parse(&request.branch_info.tree_id)?,
                    uuid_bytes::parse(&request.branch_info.branch_id)?,
                    request.node_id,
                    request.transaction_id.wrapping_neg()
                ],
            )
            .await
            .map(|_| ())
            .map_err(|e| PersistenceError::Unavailable(format!("DeleteHistoryNodes: {e}")))
    }

    pub(super) async fn read_branch(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        let branch = parse_branch_token(&request.branch_token)?;
        let branch_id = uuid_bytes::parse(&request.branch_id)?;
        let tree_id = uuid_bytes::parse(&branch.tree_id)?;
        let cursor = if !request.next_page_token.is_empty() {
            decode_json(&request.next_page_token)?
        } else if request.reverse_order {
            // The cursor is exclusive and so is the maximum node ID.
            HistoryNodeToken {
                last_node_id: request.max_node_id - 1,
                last_txn_id: MAX_TXN_ID,
            }
        } else {
            HistoryNodeToken {
                last_node_id: request.min_node_id,
                last_txn_id: MIN_TXN_ID,
            }
        };
        let (sql, args) = read_nodes_query(self.db.dialect(), request, tree_id, branch_id, &cursor);
        let nodes = read_nodes(&self.db, &sql, args, request.metadata_only).await?;
        let next_page_token = match nodes.last() {
            Some(last) if nodes.len() as i64 >= i64::from(request.page_size) => {
                encode_json(&HistoryNodeToken {
                    last_node_id: last.node_id,
                    last_txn_id: last.transaction_id,
                })?
            }
            _ => Vec::new(),
        };
        Ok(ReadHistoryBranchResponse {
            nodes,
            next_page_token,
        })
    }

    pub(super) async fn fork_branch(&self, request: &ForkHistoryBranchRequest) -> Result<()> {
        let branch_id = uuid_bytes::parse(&request.new_branch_id)?;
        let tree_id = uuid_bytes::parse(&request.fork_branch_info.tree_id)?;
        let rows = self
            .db
            .exec(
                &upsert_tree_sql(self.db.dialect()),
                args![
                    request.shard_id,
                    tree_id,
                    branch_id,
                    &request.tree_info.data,
                    request.tree_info.encoding_type.as_str()
                ],
            )
            .await?;
        check_upserted(rows, "row to be affected for tree table")
    }

    pub(super) async fn delete_branch(&self, request: &DeleteHistoryBranchRequest) -> Result<()> {
        const OP: &str = "DeleteHistoryBranch";
        let branch_id = uuid_bytes::parse(&request.branch_info.branch_id)?;
        let tree_id = uuid_bytes::parse(&request.branch_info.tree_id)?;
        let mut tx = self.db.begin(OP).await?;
        let result = async {
            tx.exec(
                "DELETE FROM history_tree WHERE shard_id = ? AND tree_id = ? AND branch_id = ?",
                args![request.shard_id, &tree_id, branch_id],
            )
            .await?;
            for range in &request.branch_ranges {
                tx.exec(
                    "DELETE FROM history_node WHERE shard_id = ? AND tree_id = ? \
                     AND branch_id = ? AND node_id >= ?",
                    args![
                        request.shard_id,
                        &tree_id,
                        uuid_bytes::parse(&range.branch_id)?,
                        range.begin_node_id
                    ],
                )
                .await?;
            }
            Ok(())
        }
        .await;
        tx.finish(OP, result).await
    }

    /// Unlike Go, which returns an empty tree when the query fails, this returns the error. A
    /// caller that took the tree for empty would delete history that other branches still use.
    pub(super) async fn tree_containing_branch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
    ) -> Result<Vec<DataBlob>> {
        let branch = parse_branch_token(branch_token)?;
        let tree_id = uuid_bytes::parse(&branch.tree_id)?;
        let rows = self
            .db
            .query(
                "SELECT data, data_encoding FROM history_tree WHERE shard_id = ? AND tree_id = ?",
                args![shard_id, tree_id],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| r.blob(0))
            .collect::<Result<_, DbError>>()?)
    }

    pub(super) async fn all_tree_branches(
        &self,
        request: &PageRequest,
    ) -> Result<GetAllHistoryTreeBranchesResponse> {
        if request.page_size <= 0 {
            return Err(PersistenceError::Other(format!(
                "PageSize must be greater than 0, but was {}",
                request.page_size
            )));
        }
        let last: HistoryTreeBranchToken = if request.next_page_token.is_empty() {
            HistoryTreeBranchToken::default()
        } else {
            decode_json(&request.next_page_token)?
        };
        let (filter, mut args) = match self.db.dialect() {
            Dialect::MySql => (
                "(shard_id = ? AND ((tree_id = ? AND branch_id > ?) OR tree_id > ?)) \
                 OR shard_id > ?",
                args![
                    last.shard_id,
                    &last.tree_id,
                    &last.branch_id,
                    &last.tree_id,
                    last.shard_id
                ],
            ),
            Dialect::Postgres | Dialect::Sqlite => (
                "(shard_id, tree_id, branch_id) > (?, ?, ?)",
                args![last.shard_id, &last.tree_id, &last.branch_id],
            ),
        };
        args.push(request.page_size.into());
        let sql = format!(
            "SELECT shard_id, tree_id, branch_id, data, data_encoding FROM history_tree \
             WHERE {filter} ORDER BY shard_id, tree_id, branch_id LIMIT ?"
        );
        let rows = self.db.query(&sql, args).await?;
        let mut response = GetAllHistoryTreeBranchesResponse::default();
        for row in &rows {
            response.branches.push(HistoryBranchDetail {
                tree_id: uuid_bytes::to_string(&row.bytes(1)?),
                branch_id: uuid_bytes::to_string(&row.bytes(2)?),
                data: row.bytes(3)?,
                encoding: row.string(4)?,
            });
        }
        if let Some(row) = rows.last()
            && rows.len() as i64 >= i64::from(request.page_size)
        {
            response.next_page_token = encode_json(&HistoryTreeBranchToken {
                shard_id: row.i32(0)?,
                tree_id: row.bytes(1)?,
                branch_id: row.bytes(2)?,
            })?;
        }
        Ok(response)
    }
}
