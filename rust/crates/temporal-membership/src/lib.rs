//! Cluster membership: which hosts run each Temporal service, and which of them owns a key.
//!
//! Compatible on the wire and in every lookup result with Temporal's `common/membership/ringpop` on
//! ringpop-go v0.1.3. See `doc/memory/membership.md` for the protocol and the deliberate differences.
//!
//! - [`RingpopMonitor`] joins the cluster and hands out a [`ServiceResolver`] per service.
//! - [`ClusterMembershipStore`] is the `cluster_membership` table, through which hosts find each other at
//!   startup. The persistence layer implements it.
//! - [`swim`] is the gossip protocol, [`hashring`] the consistent hash ring.

#[cfg(test)]
mod golden;
mod gradual;
pub mod hashring;
mod host_info;
mod monitor;
mod resolver;
mod store;
pub mod swim;

pub use host_info::HostInfo;
pub use monitor::{
    Monitor, MonitorConfig, MonitorError, RingpopMonitor, ServiceName, broadcast_host_port,
    next_aligned,
};
pub use resolver::{ChangedEvent, ResolverError, RingpopResolver, ServiceResolver};
pub use store::{
    ClusterMember, ClusterMembershipStore, GetClusterMembersRequest, GetClusterMembersResponse,
    PruneClusterMembershipRequest, StoreError, UpsertClusterMembershipRequest,
};
/// Every host of a cluster has to compute the same values.
pub use temporal_common::farm;
