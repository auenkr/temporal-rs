//! Cassandra cluster discovery and metadata, matching the Go partition-zero tables.
use super::{Prepared, driver_error, unavailable};
use async_trait::async_trait;
use scylla::{
    response::{PagingState, PagingStateResponse, query_result::QueryResult},
    statement::unprepared::Statement,
    value::{CqlTimestamp, CqlValue, Row},
};
use std::{net::IpAddr, time::Duration};
use temporal_persistence::{
    DataBlob, PersistenceError, Result, store::ClusterMetadataStore, time, types::*,
};
use uuid::Uuid;

pub struct CassandraCluster {
    session: Prepared,
}
impl CassandraCluster {
    pub fn new(session: impl Into<Prepared>) -> Self {
        Self {
            session: session.into(),
        }
    }
    async fn page(
        &self,
        sql: String,
        args: Vec<CqlValue>,
        size: i32,
        token: &[u8],
    ) -> Result<(QueryResult, Vec<u8>)> {
        let mut statement = Statement::new(sql);
        if size > 0 {
            statement.set_page_size(size);
        }
        let state = if token.is_empty() {
            PagingState::start()
        } else {
            PagingState::new_from_raw_bytes(token)
        };
        let (rows, state) = self
            .session
            .query_single_page(statement, args, state)
            .await
            .map_err(driver_error)?;
        let next = match state {
            PagingStateResponse::NoMorePages => vec![],
            PagingStateResponse::HasMorePages { state } => state
                .as_bytes_slice()
                .map(|b| b.to_vec())
                .unwrap_or_default(),
        };
        Ok((rows, next))
    }
}
fn host(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).map_err(|e| PersistenceError::InvalidArgument(e.to_string()))
}
fn timestamp(t: CqlTimestamp) -> Result<time::Time> {
    time::Time::from_timestamp_millis(t.0)
        .ok_or_else(|| unavailable("invalid membership timestamp"))
}
type MetadataRow = (Vec<u8>, String, i64);
fn metadata((data, encoding, version): MetadataRow) -> ClusterMetadata {
    ClusterMetadata {
        cluster_metadata: DataBlob::from_row(data, &encoding),
        version,
    }
}
type MemberRow = (
    Uuid,
    IpAddr,
    i16,
    i8,
    CqlTimestamp,
    CqlTimestamp,
    CqlTimestamp,
    Option<i32>,
);
#[async_trait]
impl ClusterMetadataStore for CassandraCluster {
    fn name(&self) -> &str {
        "cassandra"
    }
    async fn list_cluster_metadata(&self, r: &PageRequest) -> Result<ListClusterMetadataResponse> {
        let (result,next_page_token)=self.page("SELECT data,data_encoding,version FROM cluster_metadata_info WHERE metadata_partition=0".into(),vec![],r.page_size,&r.next_page_token).await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let cluster_metadata = rows
            .rows::<MetadataRow>()
            .map_err(unavailable)?
            .map(|r| r.map(metadata).map_err(unavailable))
            .collect::<Result<_>>()?;
        Ok(ListClusterMetadataResponse {
            cluster_metadata,
            next_page_token,
        })
    }
    async fn get_cluster_metadata(&self, name: &str) -> Result<ClusterMetadata> {
        let rows=self.session.query_unpaged("SELECT data,data_encoding,version FROM cluster_metadata_info WHERE metadata_partition=0 AND cluster_name=?",(name,)).await.map_err(driver_error)?.into_rows_result().map_err(unavailable)?;
        rows.maybe_first_row::<MetadataRow>()
            .map_err(unavailable)?
            .map(metadata)
            .ok_or_else(|| {
                PersistenceError::NotFound(
                    "operation GetClusterMetadata encountered not found".into(),
                )
            })
    }
    async fn save_cluster_metadata(&self, r: &SaveClusterMetadataRequest) -> Result<bool> {
        let blob = &r.cluster_metadata;
        let encoding = blob.encoding_type.as_str();
        let result=if r.version==0 {
 self.session.query_unpaged("INSERT INTO cluster_metadata_info (metadata_partition,cluster_name,data,data_encoding,version) VALUES (0,?,?,?,1) IF NOT EXISTS",(&r.cluster_name,&blob.data,encoding)).await
 }else{
 self.session.query_unpaged("UPDATE cluster_metadata_info SET data=?,data_encoding=?,version=? WHERE metadata_partition=0 AND cluster_name=? IF version=?",(&blob.data,encoding,r.version.wrapping_add(1),&r.cluster_name,r.version)).await
 }.map_err(driver_error)?;
        let row = result
            .into_rows_result()
            .map_err(unavailable)?
            .first_row::<Row>()
            .map_err(unavailable)?;
        match row.columns.first() {
            Some(Some(CqlValue::Boolean(true))) => Ok(true),
            Some(Some(CqlValue::Boolean(false))) => Err(unavailable(
                "SaveClusterMetadata operation encountered concurrent write.",
            )),
            _ => Err(unavailable("missing applied flag")),
        }
    }
    async fn delete_cluster_metadata(&self, name: &str) -> Result<()> {
        self.session
            .query_unpaged(
                "DELETE FROM cluster_metadata_info WHERE metadata_partition=0 AND cluster_name=?",
                (name,),
            )
            .await
            .map_err(driver_error)?;
        Ok(())
    }
    async fn get_cluster_members(
        &self,
        r: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse> {
        let mut sql = String::from(
            "SELECT host_id,rpc_address,rpc_port,role,session_start,last_heartbeat,toTimestamp(now()),TTL(session_start) FROM cluster_membership WHERE membership_partition=0",
        );
        let mut args = vec![];
        if let Some(id) = r.host_id_equals.as_ref().filter(|v| !v.is_empty()) {
            sql.push_str(" AND host_id=?");
            args.push(CqlValue::Uuid(host(id)?));
        }
        if let Some(ip) = r.rpc_address_equals {
            sql.push_str(" AND rpc_address=?");
            args.push(CqlValue::Inet(ip));
        }
        if r.role_equals != ServiceType::All {
            sql.push_str(" AND role=?");
            args.push(CqlValue::TinyInt(r.role_equals as i8));
        }
        if let Some(t) = r.session_started_after.filter(|t| *t != time::zero()) {
            sql.push_str(" AND session_start>?");
            args.push(CqlValue::Timestamp(CqlTimestamp(t.timestamp_millis())));
        }
        if let Some(d) = r.last_heartbeat_within.filter(|d| !d.is_zero()) {
            sql.push_str(" AND last_heartbeat>?");
            args.push(CqlValue::Timestamp(CqlTimestamp(
                (time::now() - d).timestamp_millis(),
            )));
        }
        sql.push_str(" ALLOW FILTERING");
        let (result, next_page_token) = self
            .page(sql, args, r.page_size, &r.next_page_token)
            .await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut active_members = vec![];
        for row in rows.rows::<MemberRow>().map_err(unavailable)? {
            let (id, ip, port, role, start, heartbeat, now, ttl) = row.map_err(unavailable)?;
            active_members.push(ClusterMember {
                host_id: id.as_bytes().to_vec(),
                rpc_address: Some(ip),
                rpc_port: port as u16,
                role: ServiceType::from_i64(role.into())
                    .ok_or_else(|| unavailable("unknown member role"))?,
                session_start: timestamp(start)?,
                last_heartbeat: timestamp(heartbeat)?,
                record_expiry: timestamp(now)?
                    + Duration::from_secs(ttl.unwrap_or_default().max(0) as u64),
            });
        }
        Ok(GetClusterMembersResponse {
            active_members,
            next_page_token,
        })
    }
    async fn upsert_cluster_membership(&self, r: &UpsertClusterMembershipRequest) -> Result<()> {
        let ttl = i32::try_from(r.record_expiry.as_secs())
            .map_err(|e| PersistenceError::InvalidArgument(e.to_string()))?;
        self.session.query_unpaged("INSERT INTO cluster_membership (membership_partition,host_id,rpc_address,rpc_port,role,session_start,last_heartbeat) VALUES (0,?,?,?,?,?,?) USING TTL ?",(host(&r.host_id)?,r.rpc_address,r.rpc_port as i16,r.role as i8,CqlTimestamp(r.session_start.timestamp_millis()),CqlTimestamp(time::now().timestamp_millis()),ttl)).await.map_err(driver_error)?;
        Ok(())
    }
    async fn prune_cluster_membership(&self) -> Result<()> {
        // Cassandra expires membership rows via their TTL.
        Ok(())
    }
}
