//! `common/membership/ringpop/factory.go`.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use temporal_common::go;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_config::Config;
use temporal_dynamicconfig::{Collection, Global, Setting, keys};
use temporal_membership::{
    ClusterMember, ClusterMembershipStore, GetClusterMembersRequest, GetClusterMembersResponse,
    Monitor, MonitorConfig, PruneClusterMembershipRequest, RingpopMonitor, ServiceName,
    ServiceResolver, StoreError, UpsertClusterMembershipRequest,
};
use temporal_persistence::manager::ClusterMetadataManager;
use temporal_persistence::types::{self, ServiceType};
use temporal_rpc::client::Target;
use temporal_rpc::server::listen_ip;
use temporal_rpc::tls::TlsProvider;
use temporal_tchannel::{Channel, ChannelOptions, TlsOptions};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

const DEFAULT_MAX_JOIN_DURATION: Duration = Duration::from_secs(10);
const PERSISTENCE_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn max_join_duration(config: &Config) -> Duration {
    match config.global.membership.max_join_duration {
        go::Duration(0) => DEFAULT_MAX_JOIN_DURATION,
        configured => configured.to_std(),
    }
}

/// Listens on the membership port, but does not join yet.
pub(super) async fn monitor(
    name: ServiceName,
    config: &Config,
    dynamic_config: &Arc<Collection>,
    tls: &TlsProvider,
    store: ClusterMetadataManager,
) -> Result<(Arc<RingpopMonitor>, Channel), String> {
    let broadcast_address = match config.global.membership.broadcast_address.as_str() {
        "" => None,
        address => Some(address.parse::<IpAddr>().map_err(|_| {
            format!("ringpop config malformed `broadcastAddress` param: {address}")
        })?),
    };
    let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
    let current = scope::background(caller, store.get_current_cluster_metadata());
    let current = tokio::time::timeout(PERSISTENCE_TIMEOUT, current)
        .await
        .map_err(|_| "Failed to get current cluster ID: context deadline exceeded".to_owned())?
        .map_err(|e| format!("Failed to get current cluster ID: {e}"))?
        .metadata;
    let id = current
        .use_cluster_id_membership
        .then_some(current.cluster_id.as_str());

    let duration = |setting: &'static Setting<go::Duration, Global>| {
        setting.get(dynamic_config).get().to_std()
    };
    let (join_alignment, join_window) = match name {
        ServiceName::Matching => (
            duration(&keys::MATCHING_ALIGN_MEMBERSHIP_CHANGE),
            duration(&keys::MATCHING_GRADUAL_MEMBERSHIP_CHANGE),
        ),
        ServiceName::History => (
            duration(&keys::HISTORY_ALIGN_MEMBERSHIP_CHANGE),
            Duration::ZERO,
        ),
        _ => (Duration::ZERO, Duration::ZERO),
    };
    let replica_points = keys::RINGPOP_REPLICA_POINTS.get(dynamic_config).get();
    let settings = MonitorConfig {
        app: MonitorConfig::app_name(id),
        broadcast_address,
        max_join_duration: max_join_duration(config),
        propagation_time: duration(&keys::RINGPOP_APPROXIMATE_MAX_PROPAGATION_TIME),
        join_alignment,
        join_window,
        replica_points: u32::try_from(replica_points)
            .map_err(|_| format!("invalid system.ringpopReplicaPoints {replica_points}"))?,
        ..MonitorConfig::new(name, service_ports(config)?)
    };
    let channel = listen(name, config, dynamic_config, tls).await?;
    let monitor = RingpopMonitor::new(settings, channel.clone(), Arc::new(Members(store)));
    Ok((Arc::new(monitor), channel))
}

fn service_ports(config: &Config) -> Result<HashMap<ServiceName, u16>, String> {
    let mut ports = HashMap::new();
    for (name, service) in &config.services {
        // Go ignores sections that it does not know, too.
        if let Ok(name) = name.parse::<ServiceName>() {
            let port = service.rpc.grpc_port;
            let port =
                u16::try_from(port).map_err(|_| format!("invalid grpcPort {port} of {name}"))?;
            ports.insert(name, port);
        }
    }
    Ok(ports)
}

async fn listen(
    name: ServiceName,
    config: &Config,
    dynamic_config: &Arc<Collection>,
    tls: &TlsProvider,
) -> Result<Channel, String> {
    let rpc = &config.services[name.as_str()].rpc;
    let port = u16::try_from(rpc.membership_port)
        .map_err(|_| format!("invalid membershipPort {}", rpc.membership_port))?;
    let address = SocketAddr::new(listen_ip(rpc)?, port);
    let tls = if keys::ENABLE_RINGPOP_TLS.get(dynamic_config).get() {
        let (Some(server), Some(client)) = (tls.internode_server()?, tls.internode_client()?)
        else {
            return Err("system.enableRingpopTLS requires global.tls.internode".into());
        };
        Some(TlsOptions {
            server: server.config(),
            client: client.config,
            server_name: client.server_name,
        })
    } else {
        None
    };
    let options = ChannelOptions {
        tls,
        ..Default::default()
    };
    let channel = Channel::new(format!("{name}-ringpop"), options);
    let listener = TcpListener::bind(address)
        .await
        .map_err(|e| format!("Failed to start ringpop listener on {address}: {e}"))?;
    channel
        .serve(listener)
        .map_err(|e| format!("Failed to serve ringpop listener on {address}: {e}"))?;
    Ok(channel)
}

/// The members of a service as the target of a connection (`membership.GRPCResolver`).
pub(super) fn target(monitor: &dyn Monitor, service: ServiceName) -> Result<Target, String> {
    const LISTENER: &str = "local-frontend";
    let name = service.as_str().to_owned();
    let Ok(resolver) = monitor.resolver(service) else {
        // Go notices only when something uses the connection, which not all services do.
        tracing::warn!("services.{name} is not configured, so requests to it will time out");
        let addresses = watch::channel(Vec::new()).1;
        return Ok(Target::Members { name, addresses });
    };
    let (listener, mut changes) = mpsc::channel(1);
    resolver
        .add_listener(LISTENER, listener)
        .map_err(|e| e.to_string())?;
    let (sender, addresses) = watch::channel(available(&*resolver));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                change = changes.recv() => if change.is_none() { break },
                () = sender.closed() => break,
            }
            let addresses = available(&*resolver);
            if !addresses.is_empty() {
                sender.send_replace(addresses);
            }
        }
        resolver.remove_listener(LISTENER);
    });
    Ok(Target::Members { name, addresses })
}

fn available(resolver: &dyn ServiceResolver) -> Vec<String> {
    let members = resolver.available_members();
    if members.is_empty() {
        resolver.request_refresh();
    }
    members.iter().map(|m| m.address().to_owned()).collect()
}

/// The table `cluster_membership`.
struct Members(ClusterMetadataManager);

fn as_system<F: Future>(future: F) -> impl Future<Output = F::Output> {
    scope::background(CallerInfo::system(caller_type::BACKGROUND_HIGH), future)
}

fn role(role: i32) -> Result<ServiceType, StoreError> {
    ServiceType::from_i64(role.into()).ok_or_else(|| format!("unknown role {role}").into())
}

#[async_trait]
impl ClusterMembershipStore for Members {
    async fn get_cluster_members(
        &self,
        request: GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, StoreError> {
        let request = types::GetClusterMembersRequest {
            last_heartbeat_within: request.last_heartbeat_within,
            rpc_address_equals: request.rpc_address,
            host_id_equals: request.host_id.map(Vec::from),
            role_equals: request.role.map(role).transpose()?.unwrap_or_default(),
            session_started_after: request.session_started_after.map(Into::into),
            next_page_token: request.next_page_token,
            page_size: i32::try_from(request.page_size)?,
        };
        let response = as_system(self.0.get_cluster_members(&request)).await?;
        Ok(GetClusterMembersResponse {
            members: response
                .active_members
                .into_iter()
                .filter_map(member)
                .collect(),
            next_page_token: response.next_page_token,
        })
    }

    async fn upsert_cluster_membership(
        &self,
        request: UpsertClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        let request = types::UpsertClusterMembershipRequest {
            role: role(request.role)?,
            host_id: request.host_id.to_vec(),
            rpc_address: request.rpc_address,
            rpc_port: request.rpc_port,
            session_start: request.session_start.into(),
            record_expiry: request.record_expiry,
        };
        Ok(as_system(self.0.upsert_cluster_membership(&request)).await?)
    }

    /// The store has a fixed limit.
    async fn prune_cluster_membership(
        &self,
        _: PruneClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        Ok(as_system(self.0.prune_cluster_membership()).await?)
    }
}

/// `None` for rows that no server writes, because nobody could connect to such a host.
fn member(row: types::ClusterMember) -> Option<ClusterMember> {
    Some(ClusterMember {
        role: row.role as i32,
        host_id: row.host_id.try_into().ok()?,
        rpc_address: row.rpc_address?,
        rpc_port: row.rpc_port,
        session_start: SystemTime::from(row.session_start),
        last_heartbeat: SystemTime::from(row.last_heartbeat),
        record_expiry: SystemTime::from(row.record_expiry),
    })
}
