//! `go/common/persistence/sql/nexus_endpoint_store.go`.

use std::sync::Arc;

use async_trait::async_trait;

use super::db::{Db, DbError, Tx, args};
use crate::error::{PersistenceError, Result};
use crate::store::NexusEndpointStore;
use crate::token::{self, NexusEndpointToken};
use crate::types::*;
use crate::uuid_bytes;

pub struct SqlNexusEndpointStore {
    db: Arc<Db>,
}

fn parse_id(id: &str) -> Result<Vec<u8>> {
    uuid_bytes::parse(id).map_err(|e| {
        PersistenceError::Internal(format!("unable to parse endpoint ID as UUID: {e}"))
    })
}

/// The table version row also serializes writers.
async fn increment_table_version(tx: &mut Tx<'_>, last_known: i64) -> Result<Result<(), DbError>> {
    let rows = if last_known == 0 {
        tx.exec(
            "INSERT INTO nexus_endpoints_partition_status (version) VALUES (1)",
            vec![],
        )
        .await
    } else {
        update_table_version(tx, last_known).await
    };
    match rows {
        Ok(1) => Ok(Ok(())),
        Ok(_) => Err(PersistenceError::nexus_table_version_conflict()),
        Err(e) => Ok(Err(e)),
    }
}

async fn update_table_version(tx: &mut Tx<'_>, last_known: i64) -> Result<i64, DbError> {
    tx.exec(
        "UPDATE nexus_endpoints_partition_status SET version = ? WHERE version = ?",
        args![last_known.wrapping_add(1), last_known],
    )
    .await
}

impl SqlNexusEndpointStore {
    pub fn new(db: Arc<Db>) -> Self {
        Self { db }
    }

    async fn upsert(
        tx: &mut Tx<'_>,
        last_known: i64,
        id: &[u8],
        endpoint: &NexusEndpoint,
    ) -> Result<()> {
        increment_table_version(tx, last_known)
            .await?
            .map_err(|e| match e {
                DbError::Dup(m) => PersistenceError::ConditionFailed(m),
                e => e.into(),
            })?;
        let data = &endpoint.data.data;
        let encoding = endpoint.data.encoding_type.as_str();
        let rows = if endpoint.version == 0 {
            tx.exec(
                "INSERT INTO nexus_endpoints (id, data, data_encoding, version) \
                 VALUES (?, ?, ?, 1)",
                args![id, data, encoding],
            )
            .await
        } else {
            tx.exec(
                "UPDATE nexus_endpoints SET data = ?, data_encoding = ?, version = ? \
                 WHERE id = ? AND version = ?",
                args![
                    data,
                    encoding,
                    endpoint.version.wrapping_add(1),
                    id,
                    endpoint.version
                ],
            )
            .await
        };
        match rows {
            Ok(1) => Ok(()),
            Ok(_) | Err(DbError::Dup(_)) => {
                Err(PersistenceError::nexus_endpoint_version_conflict())
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn delete(tx: &mut Tx<'_>, last_known: i64, id: &[u8], id_text: &str) -> Result<()> {
        match update_table_version(tx, last_known).await {
            Ok(1) => {}
            Ok(_) => {
                return Err(PersistenceError::Internal(
                    PersistenceError::nexus_table_version_conflict().to_string(),
                ));
            }
            Err(e) => return Err(PersistenceError::Internal(e.to_string())),
        }
        let rows = tx
            .exec("DELETE FROM nexus_endpoints WHERE id = ?", args![id])
            .await
            .map_err(|e| PersistenceError::Unavailable(e.to_string()))?;
        if rows != 1 {
            return Err(PersistenceError::NotFound(format!(
                "nexus endpoint not found for ID: {id_text}"
            )));
        }
        Ok(())
    }

    async fn list(
        tx: &mut Tx<'_>,
        last_id: &[u8],
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse> {
        let table_version = match tx
            .query_one(
                "SELECT version FROM nexus_endpoints_partition_status",
                vec![],
            )
            .await
            .and_then(|r| r.i64(0))
        {
            Ok(version) => version,
            Err(DbError::NoRows) => 0,
            Err(e) => return Err(e.into()),
        };
        if request.last_known_table_version != 0
            && request.last_known_table_version != table_version
        {
            return Err(PersistenceError::nexus_table_version_conflict());
        }
        let mut response = ListNexusEndpointsResponse {
            table_version,
            ..Default::default()
        };
        if request.page_size <= 0 {
            return Ok(response);
        }
        // Go orders only on PostgreSQL. The others scan the primary key anyway.
        let sql = "SELECT id, data, data_encoding, version FROM nexus_endpoints WHERE id > ? \
                   ORDER BY id LIMIT ?";
        let rows = tx.query(sql, args![last_id, request.page_size]).await?;
        for row in &rows {
            response.endpoints.push(NexusEndpoint {
                id: uuid_bytes::to_string(&row.bytes(0)?),
                data: row.blob(1)?,
                version: row.i64(3)?,
            });
        }
        if let Some(last) = rows.last()
            && rows.len() as i64 == i64::from(request.page_size)
        {
            response.next_page_token = token::encode_json(&NexusEndpointToken {
                last_id: last.bytes(0)?,
            })?;
        }
        Ok(response)
    }
}

#[async_trait]
impl NexusEndpointStore for SqlNexusEndpointStore {
    fn name(&self) -> &str {
        self.db.store_name()
    }

    /// As in Go, a version conflict leaves the transaction as `Unavailable`.
    async fn create_or_update_nexus_endpoint(
        &self,
        last_known_table_version: i64,
        endpoint: &NexusEndpoint,
    ) -> Result<()> {
        const OP: &str = "CreateOrUpdateNexusEndpoint";
        let id = parse_id(&endpoint.id)?;
        let mut tx = self.db.begin(OP).await?;
        let result = Self::upsert(&mut tx, last_known_table_version, &id, endpoint).await;
        tx.finish(OP, result).await
    }

    async fn delete_nexus_endpoint(&self, last_known_table_version: i64, id: &str) -> Result<()> {
        const OP: &str = "DeleteNexusEndpoint";
        let id_bytes = parse_id(id)?;
        let mut tx = self.db.begin(OP).await?;
        let result = Self::delete(&mut tx, last_known_table_version, &id_bytes, id).await;
        tx.finish(OP, result).await
    }

    async fn get_nexus_endpoint(&self, id: &str) -> Result<NexusEndpoint> {
        let id_bytes = parse_id(id)?;
        self.db
            .query_one(
                "SELECT data, data_encoding, version FROM nexus_endpoints WHERE id = ?",
                args![id_bytes],
            )
            .await
            .and_then(|r| {
                Ok(NexusEndpoint {
                    id: id.into(),
                    data: r.blob(0)?,
                    version: r.i64(2)?,
                })
            })
            .map_err(|e| match e {
                DbError::NoRows => {
                    PersistenceError::NotFound(format!("Nexus endpoint with ID `{id}` not found"))
                }
                e => PersistenceError::Unavailable(e.to_string()),
            })
    }

    async fn list_nexus_endpoints(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse> {
        const OP: &str = "ListNexusEndpoints";
        let last_id = if request.next_page_token.is_empty() {
            Vec::new()
        } else {
            token::decode_json::<NexusEndpointToken>(&request.next_page_token)?.last_id
        };
        let mut tx = self.db.begin(OP).await?;
        let result = Self::list(&mut tx, &last_id, request).await;
        tx.finish(OP, result).await
    }
}
