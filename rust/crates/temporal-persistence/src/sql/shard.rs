//! `go/common/persistence/sql/shard.go`.

use std::sync::Arc;

use async_trait::async_trait;

use super::db::{args, Db, DbError, Tx};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::store::ShardStore;
use crate::types::*;

pub struct SqlShardStore {
    db: Arc<Db>,
    cluster_name: String,
}

impl SqlShardStore {
    pub fn new(db: Arc<Db>, cluster_name: &str) -> Self {
        Self {
            db,
            cluster_name: cluster_name.into(),
        }
    }

    async fn select(&self, shard_id: i32) -> Result<DataBlob, DbError> {
        self.db
            .query_one(
                "SELECT data, data_encoding FROM shards WHERE shard_id = ?",
                args![shard_id],
            )
            .await?
            .blob(0)
    }
}

#[async_trait]
impl ShardStore for SqlShardStore {
    fn name(&self) -> &str {
        self.db.plugin_name()
    }

    fn cluster_name(&self) -> &str {
        &self.cluster_name
    }

    async fn get_or_create_shard(&self, request: GetOrCreateShardRequest) -> Result<DataBlob> {
        let shard_id = request.shard_id;
        let mut create = request.create_shard_info;
        loop {
            let e = match self.select(shard_id).await {
                Ok(blob) => return Ok(blob),
                Err(e) => e,
            };
            if e != DbError::NoRows {
                return Err(PersistenceError::Unavailable(format!(
                    "GetOrCreateShard: failed to get ShardID {shard_id}. Error: {e}"
                )));
            }
            let Some(create) = create.take() else {
                return Err(PersistenceError::NotFound(format!(
                    "GetOrCreateShard: ShardID {shard_id} not found. Error: {e}"
                )));
            };
            let (range_id, info) = create().map_err(|e| {
                PersistenceError::Unavailable(format!(
                    "GetOrCreateShard: failed to encode shard info for ShardID {shard_id}. \
                     Error: {e}"
                ))
            })?;
            let inserted = self
                .db
                .exec(
                    "INSERT INTO shards (shard_id, range_id, data, data_encoding) \
                     VALUES (?, ?, ?, ?)",
                    args![
                        shard_id,
                        range_id,
                        &info.data,
                        info.encoding_type.as_str()
                    ],
                )
                .await;
            match inserted {
                Ok(_) => return Ok(info),
                // Another host created it first. Read what it wrote.
                Err(DbError::Dup(_)) => {}
                Err(e) => {
                    return Err(PersistenceError::Unavailable(format!(
                        "GetOrCreateShard: failed to insert into shards table. Error: {e}"
                    )));
                }
            }
        }
    }

    async fn update_shard(&self, request: &UpdateShardRequest) -> Result<()> {
        let mut tx = self.db.begin("UpdateShard").await?;
        let result = async {
            write_lock_shard(
                &mut tx,
                request.shard_id,
                request.previous_range_id,
                request.range_id,
            )
            .await?;
            let rows = tx
                .exec(
                    "UPDATE shards SET range_id = ?, data = ?, data_encoding = ? \
                     WHERE shard_id = ?",
                    args![
                        request.range_id,
                        &request.shard_info.data,
                        request.shard_info.encoding_type.as_str(),
                        request.shard_id
                    ],
                )
                .await?;
            if rows != 1 {
                return Err(PersistenceError::Other(format!(
                    "rowsAffected returned {rows} shards instead of one"
                )));
            }
            Ok(())
        }
        .await;
        tx.finish("UpdateShard", result).await
    }

    async fn assert_shard_ownership(&self, request: &AssertShardOwnershipRequest) -> Result<()> {
        let mut tx = self.db.begin("AssertShardOwnership").await?;
        let result = read_lock_shard(&mut tx, request.shard_id, request.range_id).await;
        tx.finish("AssertShardOwnership", result).await
    }
}

fn lock_error(shard_id: i32, e: DbError) -> PersistenceError {
    PersistenceError::Unavailable(match e {
        DbError::NoRows => {
            format!("Failed to lock shard with ID {shard_id} that does not exist.")
        }
        e => format!("Failed to lock shard with ID: {shard_id}. Error: {e}"),
    })
}

async fn write_lock_shard(
    tx: &mut Tx<'_>,
    shard_id: i32,
    old_range_id: i64,
    new_range_id: i64,
) -> Result<()> {
    let sql = format!(
        "SELECT range_id FROM shards WHERE shard_id = ?{}",
        tx.dialect().for_update()
    );
    let current = tx
        .query_one(&sql, args![shard_id])
        .await
        .and_then(|r| r.i64(0))
        .map_err(|e| lock_error(shard_id, e))?;
    if current != old_range_id {
        return Err(PersistenceError::ShardOwnershipLost {
            shard_id,
            msg: format!(
                "Failed to update shard. Previous range ID: {old_range_id}; new range ID: \
                 {new_range_id}"
            ),
        });
    }
    Ok(())
}

/// Every write to an execution starts with this, so that a host that lost the shard cannot commit.
pub(super) async fn read_lock_shard(
    tx: &mut Tx<'_>,
    shard_id: i32,
    range_id: i64,
) -> Result<()> {
    let sql = format!(
        "SELECT range_id FROM shards WHERE shard_id = ?{}",
        tx.dialect().for_share()
    );
    let current = tx
        .query_one(&sql, args![shard_id])
        .await
        .and_then(|r| r.i64(0))
        .map_err(|e| lock_error(shard_id, e))?;
    if current != range_id {
        return Err(PersistenceError::ShardOwnershipLost {
            shard_id,
            msg: format!(
                "Failed to lock shard. Previous range ID: {range_id}; new range ID: {current}"
            ),
        });
    }
    Ok(())
}
