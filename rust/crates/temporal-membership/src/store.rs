use std::{net::IpAddr, time::Duration, time::SystemTime};

use async_trait::async_trait;

/// A row of `cluster_membership`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterMember {
    pub role: i32,
    pub host_id: [u8; 16],
    /// Where the host listens for membership traffic. Its gRPC port is in a gossiped label.
    pub rpc_address: IpAddr,
    pub rpc_port: u16,
    pub session_start: SystemTime,
    pub last_heartbeat: SystemTime,
    pub record_expiry: SystemTime,
}

/// Selects the members that match every condition given.
#[derive(Clone, Debug, Default)]
pub struct GetClusterMembersRequest {
    pub last_heartbeat_within: Option<Duration>,
    pub rpc_address: Option<IpAddr>,
    pub host_id: Option<[u8; 16]>,
    pub role: Option<i32>,
    pub session_started_after: Option<SystemTime>,
    pub page_size: usize,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default)]
pub struct GetClusterMembersResponse {
    pub members: Vec<ClusterMember>,
    /// Empty on the last page.
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct UpsertClusterMembershipRequest {
    pub role: i32,
    pub host_id: [u8; 16],
    pub rpc_address: IpAddr,
    pub rpc_port: u16,
    pub session_start: SystemTime,
    /// How long after this heartbeat the row may be deleted.
    pub record_expiry: Duration,
}

#[derive(Clone, Debug)]
pub struct PruneClusterMembershipRequest {
    pub max_records_pruned: usize,
}

pub type StoreError = Box<dyn std::error::Error + Send + Sync>;

/// The part of Go's `persistence.ClusterMetadataManager` that membership needs.
#[async_trait]
pub trait ClusterMembershipStore: Send + Sync + 'static {
    async fn get_cluster_members(
        &self,
        request: GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, StoreError>;

    /// Inserts or updates the row of `host_id`, setting its last heartbeat to now.
    async fn upsert_cluster_membership(
        &self,
        request: UpsertClusterMembershipRequest,
    ) -> Result<(), StoreError>;

    /// Deletes expired rows.
    async fn prune_cluster_membership(
        &self,
        request: PruneClusterMembershipRequest,
    ) -> Result<(), StoreError>;
}
