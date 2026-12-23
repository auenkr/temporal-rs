//! The scenarios of Go's monitor_test.go, with real timing on the loopback interface.

use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use temporal_membership::{
    ChangedEvent, ClusterMember, ClusterMembershipStore, GetClusterMembersRequest,
    GetClusterMembersResponse, HostInfo, Monitor, MonitorConfig, MonitorError,
    PruneClusterMembershipRequest, ResolverError, RingpopMonitor, ServiceName, ServiceResolver,
    StoreError, UpsertClusterMembershipRequest,
};
use temporal_tchannel::Channel;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc},
    time::{Instant, sleep, timeout},
};

#[path = "../../temporal-tchannel/tests/limit/mod.rs"]
mod limit;

const SERVICE: ServiceName = ServiceName::Matching;
const GRPC_PORT: u16 = 7235;

struct Store {
    members: Mutex<Vec<ClusterMember>>,
    /// Lets this many reads through.
    reads: Semaphore,
    waiting: Semaphore,
}

impl Store {
    fn new(reads: usize) -> Arc<Self> {
        Arc::new(Self {
            members: Mutex::default(),
            reads: Semaphore::new(reads),
            waiting: Semaphore::new(0),
        })
    }

    fn open() -> Arc<Self> {
        Self::new(1000)
    }
}

#[async_trait]
impl ClusterMembershipStore for Store {
    async fn get_cluster_members(
        &self,
        request: GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, StoreError> {
        self.waiting.add_permits(1);
        self.reads.acquire().await?.forget();
        let within = request.last_heartbeat_within.unwrap();
        let mut members = self.members.lock().unwrap().clone();
        members.retain(|m| m.last_heartbeat.elapsed().unwrap_or_default() < within);
        Ok(GetClusterMembersResponse {
            members,
            next_page_token: Vec::new(),
        })
    }

    async fn upsert_cluster_membership(
        &self,
        request: UpsertClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        let now = SystemTime::now();
        let mut members = self.members.lock().unwrap();
        members.retain(|member| member.host_id != request.host_id);
        members.push(ClusterMember {
            role: request.role,
            host_id: request.host_id,
            rpc_address: request.rpc_address,
            rpc_port: request.rpc_port,
            session_start: request.session_start,
            last_heartbeat: now,
            record_expiry: now + request.record_expiry,
        });
        Ok(())
    }

    async fn prune_cluster_membership(
        &self,
        _: PruneClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        Ok(())
    }
}

struct Host {
    monitor: Arc<RingpopMonitor>,
    channel: Channel,
    address: String,
}

impl Host {
    /// Hosts of one test differ in the last byte of their IP address.
    async fn new(ip: [u8; 4], store: &Arc<Store>, change: impl FnOnce(&mut MonitorConfig)) -> Self {
        let channel = Channel::new("test", Default::default());
        let listener = TcpListener::bind(SocketAddr::from((ip, 0))).await.unwrap();
        channel.serve(listener).unwrap();
        let mut config = MonitorConfig::new(SERVICE, HashMap::from([(SERVICE, GRPC_PORT)]));
        change(&mut config);
        let monitor = RingpopMonitor::new(config, channel.clone(), store.clone());
        Self {
            address: monitor.host_info().unwrap().address().to_owned(),
            monitor: Arc::new(monitor),
            channel,
        }
    }

    async fn started(ip: [u8; 4], store: &Arc<Store>) -> Self {
        let host = Self::new(ip, store, |_| {}).await;
        host.monitor.start().await.unwrap();
        host
    }

    fn resolver(&self) -> Arc<dyn ServiceResolver> {
        self.monitor.resolver(SERVICE).unwrap()
    }

    fn members(&self) -> Vec<String> {
        addresses(&self.resolver().members())
    }

    async fn sees(&self, hosts: &[&Self]) {
        let mut expected: Vec<_> = hosts.iter().map(|host| host.address.clone()).collect();
        expected.sort_unstable();
        eventually(20, async || self.members() == expected).await;
    }

    fn listen(&self) -> mpsc::Receiver<Arc<ChangedEvent>> {
        let (sender, receiver) = mpsc::channel(10);
        self.resolver().add_listener("test", sender).unwrap();
        receiver
    }

    async fn stop(&self) {
        self.monitor.stop().await;
        self.channel.close();
    }
}

fn addresses(hosts: &[HostInfo]) -> Vec<String> {
    let mut addresses: Vec<_> = hosts.iter().map(|h| h.address().to_owned()).collect();
    addresses.sort_unstable();
    addresses
}

async fn eventually(seconds: u64, check: impl AsyncFn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    while !check().await {
        assert!(
            Instant::now() < deadline,
            "not the case after {seconds} seconds"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

async fn soon<T>(future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(20), future).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn hosts_drain_and_leave() {
    let _limit = limit::seconds(120);
    let store = Store::open();
    let a = Host::started([127, 20, 0, 1], &store).await;
    let b = Host::started([127, 20, 0, 2], &store).await;
    let c = Host::started([127, 20, 0, 3], &store).await;
    for host in [&a, &b, &c] {
        host.sees(&[&a, &b, &c]).await;
        host.monitor.wait_until_initialized().await.unwrap();
    }
    assert_eq!(a.monitor.reachable_members().unwrap().len(), 3);

    let mut events = a.listen();
    let (sender, _receiver) = mpsc::channel(1);
    assert_eq!(
        a.resolver().add_listener("test", sender),
        Err(ResolverError::ListenerAlreadyExists)
    );
    b.stop().await;
    let event = soon(events.recv()).await.unwrap();
    assert_eq!(addresses(&event.removed), [b.address.as_str()]);
    assert!(event.added.is_empty() && event.changed.is_empty());
    for key in 0..100 {
        let key = key.to_string();
        let owner = a.resolver().lookup(&key).unwrap();
        assert_ne!(owner.address(), b.address);
        assert_eq!(a.resolver().lookup_n(&key, 1), std::slice::from_ref(&owner));
        soon(c.sees(&[&a, &c])).await;
        assert_eq!(c.resolver().lookup(&key).unwrap(), owner);
    }

    c.monitor.set_draining(true).unwrap();
    let event = soon(events.recv()).await.unwrap();
    assert_eq!(addresses(&event.changed), [c.address.as_str()]);
    assert!(event.added.is_empty() && event.removed.is_empty());
    assert_eq!(a.resolver().member_count(), 2);
    assert_eq!(a.resolver().available_member_count(), 1);
    c.monitor.set_draining(false).unwrap();
    soon(events.recv()).await.unwrap();
    assert_eq!(a.resolver().available_member_count(), 2);

    a.stop().await;
    c.stop().await;
    // Stopping ends the listeners and empties the ring.
    assert!(soon(events.recv()).await.is_none());
    eventually(5, async || a.resolver().member_count() == 0).await;
    assert_eq!(
        a.resolver().lookup("key"),
        Err(ResolverError::InsufficientHosts)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hosts_join_and_leave_as_scheduled() {
    let _limit = limit::seconds(120);
    let store = Store::open();
    let a = Host::started([127, 20, 1, 1], &store).await;
    let align = Duration::from_secs(4);
    let b = Host::new([127, 20, 1, 2], &store, |config| {
        config.join_alignment = align;
        config.join_window = Duration::from_secs(4);
    })
    .await;
    b.monitor.start().await.unwrap();
    let after = |time: SystemTime| {
        let since = time.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        since.as_millis() % align.as_millis()
    };
    // Between 3 and 7 seconds from the start.
    assert_eq!(a.members(), [a.address.as_str()]);
    a.sees(&[&a, &b]).await;
    assert!(after(SystemTime::now()) < 1500);

    let keys: Vec<_> = (0..200).map(|key| key.to_string()).collect();
    let owned = |by: &Host, host: &Host| {
        let owners = keys.iter().map(|key| by.resolver().lookup(key).unwrap());
        owners.filter(|o| o.address() == host.address).count()
    };
    let at_first = owned(&a, &b);
    sleep(Duration::from_secs(2)).await;
    let halfway = owned(&a, &b);
    eventually(6, async || {
        keys.iter()
            .all(|key| a.resolver().next_lookup_change(key, 1).is_none())
    })
    .await;
    let finally = owned(&a, &b);
    assert!(
        at_first < halfway && halfway < finally,
        "{at_first} {halfway} {finally}"
    );

    let leave = SystemTime::now() + Duration::from_secs(4);
    let window = Duration::from_secs(4);
    let wait = b.monitor.evict_self_at(leave, window).await.unwrap();
    assert!(wait > Duration::from_secs(12) && wait < Duration::from_secs(15));
    eventually(4, async || {
        let next = keys
            .iter()
            .filter_map(|key| a.resolver().next_lookup_change(key, 1));
        next.count() > 0
    })
    .await;
    assert_eq!(owned(&a, &b), finally);
    sleep(Duration::from_secs(5)).await;
    let halfway = owned(&a, &b);
    assert!(0 < halfway && halfway < finally, "{halfway} {finally}");
    a.sees(&[&a]).await;
    assert!(leave.elapsed().unwrap() >= Duration::from_secs(3));
    // The host declares itself faulty later.
    eventually(10, async || {
        a.monitor.reachable_members().unwrap().len() == 1
    })
    .await;
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn eviction_before_the_start_prevents_joining() {
    let _limit = limit::seconds(120);
    let store = Store::open();
    let a = Host::started([127, 20, 2, 1], &store).await;
    let b = Host::new([127, 20, 2, 2], &store, |_| {}).await;
    b.monitor.evict_self().await.unwrap();
    b.monitor.start().await.unwrap();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(a.monitor.reachable_members().unwrap().len(), 1);
    assert!(matches!(
        b.monitor.reachable_members(),
        Err(MonitorError::Swim(_))
    ));
}

/// A started host and one that is waiting for the store during its bootstrap.
async fn during_bootstrap(net: u8) -> (Host, Host, Arc<Store>, tokio::task::JoinHandle<()>) {
    let store = Store::new(1);
    let a = Host::started([127, 20, net, 1], &store).await;
    let b = Host::new([127, 20, net, 2], &store, |_| {}).await;
    let monitor = b.monitor.clone();
    let start = tokio::spawn(async move { monitor.start().await.unwrap() });
    soon(store.waiting.acquire_many(2)).await.unwrap().forget();
    (a, b, store, start)
}

#[tokio::test(flavor = "multi_thread")]
async fn eviction_during_bootstrap_prevents_joining() {
    let _limit = limit::seconds(120);
    let (a, b, store, start) = during_bootstrap(3).await;
    let leave = SystemTime::now() + Duration::from_secs(1);
    let wait = b.monitor.evict_self_at(leave, Duration::ZERO).await;
    assert_eq!(wait.unwrap(), Duration::ZERO);
    let mut events = a.listen();
    store.reads.add_permits(100);
    soon(start).await.unwrap();
    // It was a member for a moment, but never in a ring.
    eventually(10, async || {
        a.monitor.reachable_members().unwrap().len() == 1
    })
    .await;
    assert!(
        timeout(Duration::from_secs(1), events.recv())
            .await
            .is_err()
    );
    assert_eq!(a.members(), [a.address.as_str()]);
    let initialized = b.monitor.wait_until_initialized();
    let initialized = timeout(Duration::from_millis(100), initialized).await;
    assert!(initialized.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_during_bootstrap_ends_the_start() {
    let _limit = limit::seconds(120);
    let (a, b, _store, start) = during_bootstrap(4).await;
    b.stop().await;
    soon(start).await.unwrap();
    assert!(matches!(
        b.monitor.wait_until_initialized().await,
        Err(MonitorError::Stopped)
    ));
    assert_eq!(a.monitor.reachable_members().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrapping_is_retried() {
    let _limit = limit::seconds(120);
    let store = Store::open();
    let gone = Host::new([127, 20, 5, 9], &store, |_| {}).await;
    // The only other host in the table does not answer, and one answer is required.
    let member = UpsertClusterMembershipRequest {
        role: 0,
        host_id: [9; 16],
        rpc_address: [127, 20, 5, 9].into(),
        rpc_port: 1,
        session_start: SystemTime::now(),
        record_expiry: Duration::ZERO,
    };
    store.upsert_cluster_membership(member).await.unwrap();
    gone.channel.close();
    let a = Host::new([127, 20, 5, 1], &store, |config| {
        config.max_join_duration = Duration::from_secs(1);
    })
    .await;
    let start = Instant::now();
    let monitor = a.monitor.clone();
    let starting = tokio::spawn(async move { monitor.start().await });
    sleep(Duration::from_secs(3)).await;
    assert!(!starting.is_finished());
    store
        .members
        .lock()
        .unwrap()
        .retain(|m| m.host_id != [9; 16]);
    soon(starting).await.unwrap().unwrap();
    assert!(start.elapsed() > Duration::from_secs(8));
    a.sees(&[&a]).await;
}
