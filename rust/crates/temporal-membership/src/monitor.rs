use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    net::{IpAddr, SocketAddr},
    str::FromStr,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use temporal_tchannel::Channel;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::{
    ClusterMembershipStore, GetClusterMembersRequest, HostInfo, PruneClusterMembershipRequest,
    RingpopResolver, ServiceResolver, StoreError, UpsertClusterMembershipRequest,
    gradual::{MAX_WINDOW_SECONDS, SECOND, START_AT, START_WINDOW, STOP_AT, STOP_WINDOW},
    host_info::{DRAINING, SERVICE_NAME, SERVICE_PORT},
    resolver::unix_nanos,
    swim::{Node, Options, SwimError},
};

/// How long rows are kept after the last heartbeat, for people to look at.
const RECORD_EXPIRY: Duration = Duration::from_secs(48 * 60 * 60);
/// Rows with a heartbeat this recent are used to find the cluster. Heartbeats are 10 to 15 s apart; the rest
/// allows for clock skew.
const HEALTHY_HEARTBEAT: Duration = Duration::from_secs(20);
const BOOTSTRAP_ATTEMPTS: u32 = 5;
const MAX_BOOTSTRAP_HOSTS: usize = 500;
/// Joins and leaves are scheduled at most this far ahead. Hosts with a skewed clock disagree in the meantime.
const MAX_SCHEDULE_AHEAD: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ServiceName {
    Frontend,
    History,
    Matching,
    Worker,
    InternalFrontend,
}

impl ServiceName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Frontend => "frontend",
            Self::History => "history",
            Self::Matching => "matching",
            Self::Worker => "worker",
            Self::InternalFrontend => "internal-frontend",
        }
    }

    /// The value of the `role` column in `cluster_membership`.
    pub fn role(self) -> i32 {
        match self {
            Self::Frontend => 1,
            Self::History => 2,
            Self::Matching => 3,
            Self::Worker => 4,
            Self::InternalFrontend => 5,
        }
    }
}

impl fmt::Display for ServiceName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ServiceName {
    type Err = MonitorError;

    fn from_str(name: &str) -> Result<Self, MonitorError> {
        [
            Self::Frontend,
            Self::History,
            Self::Matching,
            Self::Worker,
            Self::InternalFrontend,
        ]
        .into_iter()
        .find(|service| service.as_str() == name)
        .ok_or(MonitorError::UnknownService)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MonitorError {
    #[error("service not tracked by Monitor")]
    UnknownService,
    #[error("invalid membership address: {0}")]
    Address(String),
    #[error("cluster membership store: {0}")]
    Store(#[from] StoreError),
    #[error(transparent)]
    Swim(#[from] SwimError),
    #[error("membership monitor is stopped")]
    Stopped,
}

#[derive(Clone, Debug)]
pub struct MonitorConfig {
    /// Keeps clusters apart. See [`MonitorConfig::app_name`].
    pub app: String,
    /// The service that this process runs.
    pub service: ServiceName,
    /// The gRPC port of every service. Each gets a resolver.
    pub service_ports: HashMap<ServiceName, u16>,
    /// The IP to advertise instead of the one the channel listens on.
    pub broadcast_address: Option<IpAddr>,
    /// `global.membership.maxJoinDuration`
    pub max_join_duration: Duration,
    /// `system.ringpopApproximateMaxPropagationTime`
    pub propagation_time: Duration,
    /// Join at a multiple of this duration. Zero means at once. `history.alignMembershipChange` or
    /// `matching.alignMembershipChange`, zero for other services.
    pub join_alignment: Duration,
    /// `matching.gradualMembershipChange`, zero for other services.
    pub join_window: Duration,
    /// `system.ringpopReplicaPoints`
    pub replica_points: u32,
    pub swim: Options,
}

impl MonitorConfig {
    /// The defaults of Temporal's static and dynamic configuration.
    pub fn new(service: ServiceName, service_ports: HashMap<ServiceName, u16>) -> Self {
        Self {
            app: Self::app_name(None),
            service,
            service_ports,
            broadcast_address: None,
            max_join_duration: Duration::from_secs(10),
            propagation_time: Duration::from_secs(3),
            join_alignment: Duration::ZERO,
            join_window: Duration::ZERO,
            replica_points: 100,
            swim: Options::default(),
        }
    }

    /// The application name of a cluster. Pass its id if its metadata has `use_cluster_id_membership`.
    pub fn app_name(cluster_id: Option<&str>) -> String {
        cluster_id.map_or_else(|| "temporal".to_owned(), |id| format!("temporal-{id}"))
    }
}

/// Knows which hosts run which service.
#[async_trait]
pub trait Monitor: Send + Sync {
    /// Joins the cluster. Call it when this process is ready for requests from other hosts. Returns early
    /// and without an error if the monitor is stopped or evicted in the meantime.
    async fn start(&self) -> Result<(), MonitorError>;

    /// Leaves the cluster if necessary and ends all activity.
    async fn stop(&self);

    /// Leaves the cluster at once. If this host has not joined yet, it never will. Keep serving for a while
    /// afterwards, because others may not know yet.
    async fn evict_self(&self) -> Result<(), MonitorError>;

    /// Leaves at a time that is the same for all hosts, or over a window from then on. Keep the process alive
    /// for as long as the result says. The resolution is one second. Times too far ahead or in the past mean
    /// at once.
    async fn evict_self_at(
        &self,
        as_of: SystemTime,
        window: Duration,
    ) -> Result<Duration, MonitorError>;

    fn resolver(&self, service: ServiceName) -> Result<Arc<dyn ServiceResolver>, MonitorError>;

    /// The membership addresses of all reachable hosts.
    fn reachable_members(&self) -> Result<Vec<String>, MonitorError>;

    /// Waits until the cluster has been joined.
    async fn wait_until_initialized(&self) -> Result<(), MonitorError>;

    /// Tells others whether to avoid sending requests to this host.
    fn set_draining(&self, draining: bool) -> Result<(), MonitorError>;

    /// How long changes usually take at most to reach all hosts.
    fn approximate_max_propagation_time(&self) -> Duration;
}

/// The [`Monitor`] that gossips with the other hosts.
pub struct RingpopMonitor {
    config: MonitorConfig,
    channel: Channel,
    store: Arc<dyn ClusterMembershipStore>,
    host_id: [u8; 16],
    resolvers: HashMap<ServiceName, Arc<RingpopResolver>>,
    state: Mutex<State>,
    initialized: CancellationToken,
    stopped: CancellationToken,
}

#[derive(Default)]
struct State {
    started: bool,
    /// We are leaving, or must not join in the first place.
    evicted: bool,
    /// Our role is known to others.
    joined: bool,
    node: Option<Arc<Node>>,
}

impl RingpopMonitor {
    /// `channel` must already be listening. It belongs to the caller, who closes it after stopping the
    /// monitor.
    pub fn new(
        config: MonitorConfig,
        channel: Channel,
        store: Arc<dyn ClusterMembershipStore>,
    ) -> Self {
        let resolvers = config.service_ports.iter().map(|(service, port)| {
            let resolver = RingpopResolver::new(*service, *port, config.replica_points);
            (*service, Arc::new(resolver))
        });
        Self {
            resolvers: resolvers.collect(),
            config,
            channel,
            store,
            host_id: uuid::Uuid::new_v4().into_bytes(),
            state: Mutex::default(),
            initialized: CancellationToken::new(),
            stopped: CancellationToken::new(),
        }
    }

    /// This host as others see it, whether it has joined or not.
    pub fn host_info(&self) -> Result<HostInfo, MonitorError> {
        let port = self.service_port()?;
        let address = broadcast_host_port(&self.channel, self.config.broadcast_address)?;
        Ok(HostInfo::new(
            join_host_port(address.ip(), port),
            Default::default(),
        ))
    }

    fn service_port(&self) -> Result<u16, MonitorError> {
        let port = self.config.service_ports.get(&self.config.service);
        port.copied().ok_or(MonitorError::UnknownService)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn node(&self) -> Result<Arc<Node>, MonitorError> {
        let node = self.state().node.clone();
        node.filter(|node| node.is_ready())
            .ok_or(MonitorError::Swim(SwimError::NotBootstrapped))
    }

    /// Marks this host as leaving. Returns the node if there is something to leave.
    fn mark_evicted(&self) -> Option<Arc<Node>> {
        let mut state = self.state();
        state.evicted = true;
        if !state.joined {
            tracing::info!("evicted before joining the membership, will not join");
            return None;
        }
        state.node.clone()
    }

    /// Makes this host discoverable, and keeps it so until the monitor stops.
    async fn start_heartbeat(&self, address: SocketAddr) -> Result<(), MonitorError> {
        let prune = PruneClusterMembershipRequest {
            max_records_pruned: 10,
        };
        self.store.prune_cluster_membership(prune).await?;
        let request = UpsertClusterMembershipRequest {
            role: self.config.service.role(),
            host_id: self.host_id,
            rpc_address: address.ip(),
            rpc_port: address.port(),
            session_start: SystemTime::now(),
            record_expiry: RECORD_EXPIRY,
        };
        self.store
            .upsert_cluster_membership(request.clone())
            .await?;
        let store = self.store.clone();
        let heartbeat = async move {
            loop {
                sleep(Duration::from_secs(10 + rand::random_range(0..=5))).await;
                if let Err(err) = store.upsert_cluster_membership(request.clone()).await {
                    tracing::error!(%err, "membership heartbeat failed");
                }
            }
        };
        tokio::spawn(self.stopped.clone().run_until_cancelled_owned(heartbeat));
        Ok(())
    }

    async fn bootstrap(&self, node: &Arc<Node>) -> Result<(), MonitorError> {
        for attempt in 1.. {
            let result: Result<(), MonitorError> = async {
                let hosts = self.bootstrap_hosts().await?;
                tracing::info!(?hosts, "membership bootstrap hosts fetched");
                Ok(node.bootstrap(hosts, self.config.max_join_duration).await?)
            }
            .await;
            match result {
                Err(err) if attempt < BOOTSTRAP_ATTEMPTS => {
                    tracing::warn!(%err, attempt, "membership bootstrap failed, retrying");
                    sleep(jitter(HEALTHY_HEARTBEAT / 2, 0.8..1.0)).await;
                }
                result => return result,
            }
        }
        unreachable!("the last attempt returns")
    }

    async fn bootstrap_hosts(&self) -> Result<Vec<String>, StoreError> {
        let mut hosts = BTreeSet::new();
        let mut next_page_token = Vec::new();
        loop {
            let request = GetClusterMembersRequest {
                last_heartbeat_within: Some(HEALTHY_HEARTBEAT),
                page_size: 1000,
                next_page_token,
                ..Default::default()
            };
            let response = self.store.get_cluster_members(request).await?;
            let members = response.members.iter();
            hosts.extend(members.map(|host| join_host_port(host.rpc_address, host.rpc_port)));
            next_page_token = response.next_page_token;
            if next_page_token.is_empty() || hosts.len() >= MAX_BOOTSTRAP_HOSTS {
                return Ok(hosts.into_iter().collect());
            }
        }
    }

    /// Tells others what this host does, which puts it on their rings, and starts our own.
    fn advertise(&self, node: &Arc<Node>) -> Result<(), MonitorError> {
        let align = self.config.join_alignment;
        if !align.is_zero() {
            let join = next_aligned(SystemTime::now() + self.config.propagation_time, align);
            let until = join
                .duration_since(SystemTime::now())
                .unwrap_or(Duration::ZERO);
            if !until.is_zero() && until < MAX_SCHEDULE_AHEAD {
                let window = whole_window(self.config.join_window);
                if !window.is_zero() {
                    node.set_label(START_WINDOW, &window.as_secs().to_string())?;
                }
                node.set_label(START_AT, &unix_seconds(join))?;
                // The labels have done their work by then. When exactly does not matter.
                let clear_after =
                    until + window + jitter(2 * self.config.propagation_time, 0.8..1.2);
                let node = node.clone();
                let clear = async move {
                    sleep(clear_after).await;
                    let _ = node.remove_label(START_AT);
                    let _ = node.remove_label(START_WINDOW);
                };
                tokio::spawn(self.stopped.clone().run_until_cancelled_owned(clear));
            }
        }
        node.set_label(SERVICE_PORT, &self.service_port()?.to_string())?;
        // Last, because this one makes others take note of the host.
        node.set_label(SERVICE_NAME, self.config.service.as_str())?;
        for resolver in self.resolvers.values() {
            resolver.start(node.clone(), self.stopped.clone());
        }
        Ok(())
    }

    async fn join(&self) -> Result<(), MonitorError> {
        let address = broadcast_host_port(&self.channel, self.config.broadcast_address)?;
        self.service_port()?;
        // Others may try to reach us between this and the bootstrap. We must find them first, and they us.
        self.start_heartbeat(address).await?;
        let node = {
            let mut state = self.state();
            if self.stopped.is_cancelled() {
                return Ok(());
            }
            let node = Node::new(
                self.config.app.clone(),
                join_host_port(address.ip(), address.port()),
                self.channel.clone(),
                self.config.swim,
            );
            state.node = Some(node.clone());
            node
        };
        self.bootstrap(&node).await?;
        {
            // Under the lock, so that an eviction or a stop comes either before or after joining.
            let mut state = self.state();
            if self.stopped.is_cancelled() {
                return Ok(());
            }
            if !state.evicted {
                self.advertise(&node)?;
                state.joined = true;
                self.initialized.cancel();
                return Ok(());
            }
        }
        tracing::info!("evicted while starting, not joining the membership");
        // Nobody sees us in a ring, but they should not have to find out that we are gone.
        node.self_evict().await?;
        Ok(())
    }
}

#[async_trait]
impl Monitor for RingpopMonitor {
    async fn start(&self) -> Result<(), MonitorError> {
        {
            let mut state = self.state();
            if state.started || state.evicted {
                return Ok(());
            }
            state.started = true;
        }
        tokio::select! {
            biased;
            () = self.stopped.cancelled() => Ok(()),
            result = self.join() => result,
        }
    }

    async fn stop(&self) {
        let (node, joined) = {
            let mut state = self.state();
            if !state.started || self.stopped.is_cancelled() {
                return;
            }
            self.stopped.cancel();
            state.evicted = true;
            (state.node.clone(), state.joined)
        };
        // Before leaving, so that this host does not report its own removal to its listeners.
        for resolver in self.resolvers.values() {
            resolver.stop();
        }
        let Some(node) = node else {
            return;
        };
        // Callers should have left and waited already. If not, this keeps others from having to notice.
        if joined {
            match node.self_evict().await {
                Ok(()) | Err(SwimError::SelfEvictionInProgress) => {}
                Err(err) => tracing::warn!(%err, "cannot leave the membership"),
            }
        }
        node.destroy();
    }

    async fn evict_self(&self) -> Result<(), MonitorError> {
        if let Some(node) = self.mark_evicted() {
            node.self_evict().await?;
        }
        Ok(())
    }

    async fn evict_self_at(
        &self,
        as_of: SystemTime,
        window: Duration,
    ) -> Result<Duration, MonitorError> {
        let Some(node) = self.mark_evicted() else {
            return Ok(Duration::ZERO);
        };
        let until = as_of
            .duration_since(SystemTime::now())
            .unwrap_or(Duration::ZERO);
        if until.is_zero() || until >= MAX_SCHEDULE_AHEAD {
            node.self_evict().await?;
            return Ok(Duration::ZERO);
        }
        let window = whole_window(window);
        // The window goes first, so that nobody sees the time without it.
        if !window.is_zero() {
            node.set_label(STOP_WINDOW, &window.as_secs().to_string())?;
        }
        node.set_label(STOP_AT, &unix_seconds(as_of))?;
        let propagation = self.config.propagation_time;
        let leave_after = until + window + jitter(propagation, 0.8..1.2);
        tokio::spawn(async move {
            sleep(leave_after).await;
            // Fails if the monitor was stopped before.
            let _ = node.self_evict().await;
        });
        Ok(leave_after + propagation)
    }

    fn resolver(&self, service: ServiceName) -> Result<Arc<dyn ServiceResolver>, MonitorError> {
        match self.resolvers.get(&service) {
            Some(resolver) => Ok(resolver.clone()),
            None => Err(MonitorError::UnknownService),
        }
    }

    fn reachable_members(&self) -> Result<Vec<String>, MonitorError> {
        let members = self.node()?.reachable_members().into_iter();
        Ok(members.map(|member| member.address).collect())
    }

    async fn wait_until_initialized(&self) -> Result<(), MonitorError> {
        tokio::select! {
            biased;
            () = self.initialized.cancelled() => Ok(()),
            () = self.stopped.cancelled() => Err(MonitorError::Stopped),
        }
    }

    fn set_draining(&self, draining: bool) -> Result<(), MonitorError> {
        Ok(self.node()?.set_label(DRAINING, &draining.to_string())?)
    }

    fn approximate_max_propagation_time(&self) -> Duration {
        self.config.propagation_time
    }
}

/// The address to advertise for a listening channel.
pub fn broadcast_host_port(
    channel: &Channel,
    broadcast_address: Option<IpAddr>,
) -> Result<SocketAddr, MonitorError> {
    if !channel.is_listening() {
        return Err(MonitorError::Address("channel is not listening".into()));
    }
    let listener: SocketAddr = channel
        .host_port()
        .parse()
        .map_err(|_| MonitorError::Address(channel.host_port().to_owned()))?;
    let ip = broadcast_address.unwrap_or(listener.ip());
    if broadcast_address.is_none() && ip.is_unspecified() {
        return Err(MonitorError::Address(
            "broadcastAddress required when listening on all interfaces (0.0.0.0/[::])".into(),
        ));
    }
    Ok(SocketAddr::new(ip.to_canonical(), listener.port()))
}

fn join_host_port(ip: IpAddr, port: u16) -> String {
    SocketAddr::new(ip.to_canonical(), port).to_string()
}

/// Replaces the port of a host:port.
pub(crate) fn with_port(address: &str, port: i64) -> Option<String> {
    let (host, _) = address.rsplit_once(':')?;
    if host.contains(':') && !host.starts_with('[') {
        return None;
    }
    Some(format!("{host}:{port}"))
}

/// The first multiple of `align` since the epoch that is after `time`.
pub(crate) fn next_aligned(time: SystemTime, align: Duration) -> SystemTime {
    let align = align.as_nanos();
    let elapsed = unix_nanos(time).max(0) as u128;
    let next = (elapsed / align + 1) * align;
    SystemTime::UNIX_EPOCH + Duration::from_nanos(u64::try_from(next).unwrap_or(u64::MAX))
}

fn unix_seconds(time: SystemTime) -> String {
    unix_nanos(time).div_euclid(SECOND).to_string()
}

fn whole_window(window: Duration) -> Duration {
    Duration::from_secs(window.as_secs().min(MAX_WINDOW_SECONDS as u64))
}

fn jitter(duration: Duration, factor: std::ops::Range<f64>) -> Duration {
    duration.mul_f64(rand::random_range(factor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_ports() {
        assert_eq!(with_port("1.2.3.4:5", 6).unwrap(), "1.2.3.4:6");
        assert_eq!(with_port("[::1]:5", 6).unwrap(), "[::1]:6");
        assert_eq!(with_port("1.2.3.4", 6), None);
        assert_eq!(with_port("::1", 6), None);
    }

    #[test]
    fn alignment_is_strictly_later() {
        let at = |millis| SystemTime::UNIX_EPOCH + Duration::from_millis(millis);
        let align = Duration::from_secs(10);
        assert_eq!(next_aligned(at(19_999), align), at(20_000));
        assert_eq!(next_aligned(at(20_000), align), at(30_000));
        assert_eq!(unix_seconds(at(19_999)), "19");
    }

    #[test]
    fn windows_are_whole_and_capped() {
        assert_eq!(whole_window(Duration::from_millis(1999)).as_secs(), 1);
        assert_eq!(whole_window(Duration::from_secs(999)).as_secs(), 240);
    }
}
