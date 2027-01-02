//! `go/common/persistence/sql/cluster_metadata.go`.

use std::net::IpAddr;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;

use super::db::{Db, DbError, Dialect, Row, args, convert_common_error, placeholders};
use crate::error::{PersistenceError, Result};
use crate::store::ClusterMetadataStore;
use crate::time::{from_sql, to_sql};
use crate::token::gob;
use crate::types::*;

const PARTITION: i64 = 0;

pub struct SqlClusterMetadataStore {
    db: Arc<Db>,
}

impl SqlClusterMetadataStore {
    pub fn new(db: Arc<Db>) -> Self {
        Self { db }
    }
}

fn member(row: &Row) -> Result<ClusterMember, DbError> {
    let role = row.i64(3)?;
    Ok(ClusterMember {
        host_id: row.bytes(0)?,
        rpc_address: row.string(1)?.parse().ok(),
        rpc_port: row
            .i64(2)?
            .try_into()
            .map_err(|_| DbError::Other("invalid rpc_port".into()))?,
        role: ServiceType::from_i64(role)
            .ok_or_else(|| DbError::Other(format!("unknown cluster member role {role}")))?,
        session_start: from_sql(row.time(4)?),
        last_heartbeat: from_sql(row.time(5)?),
        record_expiry: from_sql(row.time(6)?),
    })
}

/// Go's `net.IP.String`, which prints IPv4-mapped addresses as IPv4.
fn ip_text(ip: IpAddr) -> String {
    ip.to_canonical().to_string()
}

#[async_trait]
impl ClusterMetadataStore for SqlClusterMetadataStore {
    fn name(&self) -> &str {
        self.db.store_name()
    }

    /// Go does not select the cluster name, so its next page token is always the first page again.
    /// This one selects it. The token format is the same.
    async fn list_cluster_metadata(
        &self,
        request: &PageRequest,
    ) -> Result<ListClusterMetadataResponse> {
        let after = if request.next_page_token.is_empty() {
            String::new()
        } else {
            gob::decode_string(&request.next_page_token).map_err(|e| {
                PersistenceError::Internal(format!("error deserializing page token: {e}"))
            })?
        };
        let page = async {
            let rows = self
                .db
                .query(
                    "SELECT data, data_encoding, version, cluster_name FROM cluster_metadata_info \
                     WHERE metadata_partition = ? AND cluster_name > ? \
                     ORDER BY cluster_name LIMIT ?",
                    args![PARTITION, after, request.page_size],
                )
                .await?;
            let next_page_token = match rows.last() {
                Some(last) if rows.len() as i64 >= i64::from(request.page_size) => {
                    gob::encode_string(&last.string(3)?)
                }
                _ => Vec::new(),
            };
            let cluster_metadata = rows
                .iter()
                .map(|r| {
                    Ok(ClusterMetadata {
                        cluster_metadata: r.blob(0)?,
                        version: r.i64(2)?,
                    })
                })
                .collect::<Result<_, DbError>>()?;
            Ok::<_, DbError>(ListClusterMetadataResponse {
                cluster_metadata,
                next_page_token,
            })
        };
        page.await.map_err(|e| {
            PersistenceError::Unavailable(format!(
                "ListClusterMetadata operation failed. Failed to get cluster metadata rows. \
                 Error: {e}"
            ))
        })
    }

    async fn get_cluster_metadata(&self, cluster_name: &str) -> Result<ClusterMetadata> {
        self.db
            .query_one(
                "SELECT data, data_encoding, version FROM cluster_metadata_info \
                 WHERE metadata_partition = ? AND cluster_name = ?",
                args![PARTITION, cluster_name],
            )
            .await
            .and_then(|r| {
                Ok(ClusterMetadata {
                    cluster_metadata: r.blob(0)?,
                    version: r.i64(2)?,
                })
            })
            .map_err(|e| convert_common_error("GetClusterMetadata", e))
    }

    async fn save_cluster_metadata(&self, request: &SaveClusterMetadataRequest) -> Result<bool> {
        const OP: &str = "SaveClusterMetadata";
        let run = async {
            let mut tx = self.db.begin(OP).await?;
            let result = async {
                let sql = format!(
                    "SELECT version FROM cluster_metadata_info \
                     WHERE metadata_partition = ? AND cluster_name = ?{}",
                    tx.dialect().for_update()
                );
                let stored = match tx
                    .query_one(&sql, args![PARTITION, &request.cluster_name])
                    .await
                    .and_then(|r| r.i64(0))
                {
                    Ok(version) => version,
                    Err(DbError::NoRows) => 0,
                    Err(e) => {
                        return Err(PersistenceError::Unavailable(format!(
                            "SaveClusterMetadata operation failed. Error {e}"
                        )));
                    }
                };
                if request.version != stored {
                    return Err(PersistenceError::Unavailable(format!(
                        "SaveClusterMetadata encountered version mismatch, expected {} but got \
                         {stored}.",
                        request.version
                    )));
                }
                let data = &request.cluster_metadata.data;
                let encoding = request.cluster_metadata.encoding_type.as_str();
                if stored == 0 {
                    tx.exec(
                        "INSERT INTO cluster_metadata_info (metadata_partition, cluster_name, \
                         data, data_encoding, version) VALUES (?, ?, ?, ?, 1)",
                        args![PARTITION, &request.cluster_name, data, encoding],
                    )
                    .await
                } else {
                    tx.exec(
                        "UPDATE cluster_metadata_info SET data = ?, data_encoding = ?, \
                         version = ? WHERE metadata_partition = ? AND cluster_name = ?",
                        args![
                            data,
                            encoding,
                            stored.wrapping_add(1),
                            PARTITION,
                            &request.cluster_name
                        ],
                    )
                    .await
                }
                .map_err(|e| convert_common_error(OP, e))?;
                Ok(())
            }
            .await;
            tx.finish(OP, result).await
        };
        match run.await {
            Ok(()) => Ok(true),
            Err(e) => Err(PersistenceError::Unavailable(e.to_string())),
        }
    }

    async fn delete_cluster_metadata(&self, cluster_name: &str) -> Result<()> {
        self.db
            .exec(
                "DELETE FROM cluster_metadata_info \
                 WHERE metadata_partition = ? AND cluster_name = ?",
                args![PARTITION, cluster_name],
            )
            .await
            .map(|_| ())
            .map_err(|e| convert_common_error("DeleteClusterMetadata", e))
    }

    fn validate_member_cursor(&self, token: &[u8]) -> Result<()> {
        if !matches!(token.len(), 0 | 16) {
            return Err(PersistenceError::Internal(
                "page token is corrupted.".into(),
            ));
        }
        Ok(())
    }

    async fn get_cluster_members(
        &self,
        request: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse> {
        self.validate_member_cursor(&request.next_page_token)?;
        let now = Utc::now();
        let mut sql = String::from(
            "SELECT host_id, rpc_address, rpc_port, role, session_start, last_heartbeat, \
             record_expiry FROM cluster_membership WHERE membership_partition = ?",
        );
        let mut args = args![PARTITION];
        if let Some(id) = &request.host_id_equals {
            sql.push_str(" AND host_id = ?");
            args.push(id.into());
        }
        if let Some(ip) = request.rpc_address_equals {
            sql.push_str(" AND rpc_address = ?");
            args.push(ip_text(ip).into());
        }
        if request.role_equals != ServiceType::All {
            sql.push_str(" AND role = ?");
            args.push((request.role_equals as i32).into());
        }
        if let Some(within) = request.last_heartbeat_within.filter(|d| !d.is_zero()) {
            sql.push_str(" AND last_heartbeat > ?");
            args.push(to_sql(now - within).into());
        }
        sql.push_str(" AND record_expiry > ?");
        args.push(to_sql(now).into());
        if let Some(t) = request.session_started_after {
            sql.push_str(" AND session_start >= ?");
            args.push(to_sql(t).into());
        }
        if !request.next_page_token.is_empty() && request.host_id_equals.is_none() {
            sql.push_str(" AND host_id > ?");
            args.push((&request.next_page_token).into());
        }
        sql.push_str(" ORDER BY membership_partition ASC, host_id ASC");
        if request.page_size > 0 {
            sql.push_str(" LIMIT ?");
            args.push(request.page_size.into());
        }

        let active_members = self
            .db
            .query(&sql, args)
            .await
            .and_then(|rows| rows.iter().map(member).collect::<Result<Vec<_>, _>>())
            .map_err(|e| convert_common_error("GetClusterMembers", e))?;
        let next_page_token = match active_members.last() {
            Some(last) if active_members.len() as i64 == i64::from(request.page_size) => {
                last.host_id.clone()
            }
            _ => Vec::new(),
        };
        Ok(GetClusterMembersResponse {
            active_members,
            next_page_token,
        })
    }

    async fn upsert_cluster_membership(
        &self,
        request: &UpsertClusterMembershipRequest,
    ) -> Result<()> {
        let now = Utc::now();
        let (verb, suffix) = match self.db.dialect() {
            Dialect::Postgres => (
                "INSERT",
                " ON CONFLICT (membership_partition, host_id) DO UPDATE SET \
                 rpc_address = excluded.rpc_address, rpc_port = excluded.rpc_port, \
                 role = excluded.role, session_start = excluded.session_start, \
                 last_heartbeat = excluded.last_heartbeat, \
                 record_expiry = excluded.record_expiry",
            ),
            Dialect::MySql => (
                "INSERT",
                " ON DUPLICATE KEY UPDATE session_start = VALUES(session_start), \
                 last_heartbeat = VALUES(last_heartbeat), record_expiry = VALUES(record_expiry)",
            ),
            Dialect::Sqlite => ("REPLACE", ""),
        };
        let sql = format!(
            "{verb} INTO cluster_membership (membership_partition, host_id, rpc_address, \
             rpc_port, role, session_start, last_heartbeat, record_expiry) VALUES ({}){suffix}",
            placeholders(8)
        );
        self.db
            .exec(
                &sql,
                args![
                    PARTITION,
                    &request.host_id,
                    ip_text(request.rpc_address),
                    request.rpc_port,
                    request.role as i32,
                    to_sql(request.session_start),
                    to_sql(now),
                    to_sql(now + request.record_expiry)
                ],
            )
            .await
            .map(|_| ())
            .map_err(|e| convert_common_error("UpsertClusterMembership", e))
    }

    async fn prune_cluster_membership(&self) -> Result<()> {
        let sql = match self.db.dialect() {
            Dialect::Postgres => {
                "DELETE FROM cluster_membership WHERE host_id = ANY(ARRAY(\
                 SELECT host_id FROM cluster_membership \
                 WHERE membership_partition = ? AND record_expiry < ?))"
            }
            _ => {
                "DELETE FROM cluster_membership \
                 WHERE membership_partition = ? AND record_expiry < ?"
            }
        };
        self.db
            .exec(sql, args![PARTITION, to_sql(Utc::now())])
            .await
            .map(|_| ())
            .map_err(|e| convert_common_error("PruneClusterMembership", e))
    }
}
