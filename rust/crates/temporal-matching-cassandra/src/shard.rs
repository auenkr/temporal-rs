//! Shard ownership rows shared with Go's Cassandra execution store.
use super::*;
use temporal_persistence::store::ShardStore;

// Go reserves type zero and a fixed clustering key at 2000-01-01 UTC.
pub(super) const KEY: &str = "shard_id = ? AND type = 0 AND namespace_id = 10000000-1000-f000-f000-000000000000 \
    AND workflow_id = '20000000-1000-f000-f000-000000000000' \
    AND run_id = 30000000-1000-f000-f000-000000000000 AND visibility_ts = 946684800000 AND task_id = -11";
const CREATE: &str = "INSERT INTO executions (shard_id, type, namespace_id, workflow_id, run_id, \
    visibility_ts, task_id, shard, shard_encoding, range_id) VALUES (?, 0, \
    10000000-1000-f000-f000-000000000000, '20000000-1000-f000-f000-000000000000', \
    30000000-1000-f000-f000-000000000000, 946684800000, -11, ?, ?, ?) IF NOT EXISTS";

pub(super) struct CassandraShards {
    pub(super) session: Arc<Session>,
    pub(super) cluster_name: String,
}

// Failed INSERTs can return every column in executions, while failed
// conditional updates return the compared range. Only the flag is common.
fn was_applied(result: QueryResult) -> Result<bool> {
    let rows = result.into_rows_result().map_err(unavailable)?;
    let row = rows.first_row::<Row>().map_err(unavailable)?;
    match row.columns.first() {
        Some(Some(CqlValue::Boolean(value))) => Ok(*value),
        _ => Err(unavailable("missing shard conditional write result")),
    }
}

impl CassandraShards {
    async fn read(&self, id: i32) -> Result<Option<DataBlob>> {
        let query = format!("SELECT shard, shard_encoding FROM executions WHERE {KEY}");
        let rows = self
            .session
            .query_unpaged(query, (id,))
            .await
            .map_err(driver_error)?
            .into_rows_result()
            .map_err(unavailable)?;
        Ok(rows
            .maybe_first_row::<(Vec<u8>, String)>()
            .map_err(unavailable)?
            .map(|(data, encoding)| DataBlob::from_row(data, &encoding)))
    }
}

#[async_trait]
impl ShardStore for CassandraShards {
    fn name(&self) -> &str {
        "cassandra"
    }

    fn cluster_name(&self) -> &str {
        &self.cluster_name
    }

    async fn get_or_create_shard(&self, request: GetOrCreateShardRequest) -> Result<DataBlob> {
        let id = request.shard_id;
        if let Some(blob) = self.read(id).await? {
            return Ok(blob);
        }
        let missing = || PersistenceError::NotFound(format!("GetOrCreateShard: shard {id}"));
        let create = request.create_shard_info.ok_or_else(missing)?;
        let (range, blob) = create()?;
        let result = self
            .session
            .query_unpaged(CREATE, (id, &blob.data, blob.encoding_type.as_str(), range))
            .await
            .map_err(driver_error)?;
        if was_applied(result)? {
            return Ok(blob);
        }
        // A competing creator won. Never run the initializer a second time.
        self.read(id).await?.ok_or_else(missing)
    }

    async fn update_shard(&self, r: &UpdateShardRequest) -> Result<()> {
        let query = format!(
            "UPDATE executions SET shard = ?, shard_encoding = ?, range_id = ? \
             WHERE {KEY} IF range_id = ?"
        );
        let result = self
            .session
            .query_unpaged(
                query,
                (
                    &r.shard_info.data,
                    r.shard_info.encoding_type.as_str(),
                    r.range_id,
                    r.shard_id,
                    r.previous_range_id,
                ),
            )
            .await
            .map_err(driver_error)?;
        if !was_applied(result)? {
            return Err(PersistenceError::ShardOwnershipLost {
                shard_id: r.shard_id,
                msg: format!(
                    "Failed to update shard.  previous_range_id: {}",
                    r.previous_range_id
                ),
            });
        }
        Ok(())
    }

    async fn assert_shard_ownership(&self, r: &AssertShardOwnershipRequest) -> Result<()> {
        let query = format!("UPDATE executions SET range_id = ? WHERE {KEY} IF range_id = ?");
        let result = self
            .session
            .query_unpaged(query, (r.range_id, r.shard_id, r.range_id))
            .await
            .map_err(driver_error)?;
        if !was_applied(result)? {
            return Err(PersistenceError::ShardOwnershipLost {
                shard_id: r.shard_id,
                msg: format!(
                    "shard {} is no longer owned at range ID {}",
                    r.shard_id, r.range_id
                ),
            });
        }
        Ok(())
    }
}
