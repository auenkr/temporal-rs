use std::{
    future::Future,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use temporal_tchannel::{Channel, JsonError};
use tokio::{
    sync::{Notify, Semaphore, watch},
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};
use tokio_util::sync::CancellationToken;

use super::{
    core::{Core, Outcome, StateTimeouts},
    member::{Change, Member, Status},
    messages::{Join, Joined, Ping, PingReq, PingRes},
};
use crate::hashring::{HashRing, Server};

/// The TChannel service of every ringpop node.
const SERVICE: &str = "ringpop";
/// The size of ringpop's own ring. Temporal uses rings of its own.
const REPLICA_POINTS: u32 = 100;

#[derive(Debug, thiserror::Error)]
pub enum SwimError {
    #[error(transparent)]
    Call(#[from] JsonError),
    #[error("membership is not bootstrapped")]
    NotBootstrapped,
    #[error("node destroyed while attempting to join cluster")]
    Destroyed,
    #[error("joining the cluster took longer than {limit:?}, last error: {last}")]
    JoinTimeout { limit: Duration, last: String },
    #[error("ringpop is already executing a self-eviction")]
    SelfEvictionInProgress,
    #[error("label operation exceeds configured label limits")]
    LabelLimit,
    #[error("label is in the internal ringpop namespace")]
    InternalLabel,
}

/// Timing of the protocol. All nodes of a cluster should agree, so change it in tests only.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub suspect_timeout: Duration,
    pub faulty_timeout: Duration,
    pub tombstone_timeout: Duration,
    pub min_protocol_period: Duration,
    pub join_timeout: Duration,
    pub ping_timeout: Duration,
    pub ping_req_timeout: Duration,
    /// How many members are asked to ping one that did not answer.
    pub ping_req_size: usize,
    pub heal_period: Duration,
    /// Expected number of heal attempts per period in the whole cluster.
    pub heal_base_probability: f64,
    pub max_reverse_full_syncs: usize,
    /// The share of members a leaving node tells directly.
    pub self_evict_ping_ratio: f64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            suspect_timeout: Duration::from_secs(5),
            faulty_timeout: Duration::from_secs(24 * 60 * 60),
            tombstone_timeout: Duration::from_secs(60),
            min_protocol_period: Duration::from_millis(200),
            join_timeout: Duration::from_secs(1),
            ping_timeout: Duration::from_millis(1500),
            ping_req_timeout: Duration::from_secs(5),
            ping_req_size: 3,
            heal_period: Duration::from_secs(30),
            heal_base_probability: 3.0,
            max_reverse_full_syncs: 5,
            self_evict_ping_ratio: 0.4,
        }
    }
}

/// A member of a ringpop cluster.
///
/// Background tasks keep the node alive until [`Node::destroy`] is called.
pub struct Node {
    app: String,
    address: String,
    channel: Channel,
    options: Options,
    core: Mutex<Core>,
    /// Where to look for the rest of the cluster. Set by bootstrapping.
    hosts: Mutex<Vec<String>>,
    /// When bootstrapping completed.
    ready: OnceLock<Instant>,
    evicted: AtomicBool,
    destroyed: CancellationToken,
    /// Stops the gossip loop, if it runs.
    gossip: Mutex<Option<CancellationToken>>,
    pinging: tokio::sync::Mutex<()>,
    reverse_full_syncs: Arc<Semaphore>,
    timers_changed: Notify,
    reachable_changed: watch::Sender<()>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Node {
    /// Creates a node known to others as `address`, through which they must be able to reach `channel`. It
    /// answers joins at once, but takes part only after [`Node::bootstrap`].
    pub fn new(
        app: impl Into<String>,
        address: impl Into<String>,
        channel: Channel,
        options: Options,
    ) -> Arc<Self> {
        let address = address.into();
        let timeouts = StateTimeouts {
            suspect: options.suspect_timeout,
            faulty: options.faulty_timeout,
            tombstone: options.tombstone_timeout,
        };
        let node = Arc::new(Self {
            app: app.into(),
            core: Mutex::new(Core::new(address.clone(), timeouts)),
            address,
            channel,
            options,
            hosts: Mutex::default(),
            ready: OnceLock::new(),
            evicted: AtomicBool::new(false),
            destroyed: CancellationToken::new(),
            gossip: Mutex::default(),
            pinging: tokio::sync::Mutex::default(),
            reverse_full_syncs: Arc::new(Semaphore::new(options.max_reverse_full_syncs)),
            timers_changed: Notify::new(),
            reachable_changed: watch::Sender::new(()),
        });
        node.register_handlers();
        node.spawn(&node.destroyed, node.clone().timer_loop());
        node
    }

    pub fn app(&self) -> &str {
        &self.app
    }

    pub fn address(&self) -> &str {
        &self.address
    }

    pub(super) fn options(&self) -> &Options {
        &self.options
    }

    pub(super) fn core(&self) -> MutexGuard<'_, Core> {
        lock(&self.core)
    }

    pub(super) fn hosts(&self) -> Vec<String> {
        lock(&self.hosts).clone()
    }

    /// Runs an operation and lets the rest of the node know about its effects.
    pub(super) fn apply(&self, operation: impl FnOnce(&mut Core) -> Outcome) {
        let outcome = operation(&mut self.core());
        if !outcome.applied.is_empty() {
            self.timers_changed.notify_one();
        }
        if outcome.reachable_changed {
            self.reachable_changed.send_replace(());
        }
    }

    fn try_apply(
        &self,
        operation: impl FnOnce(&mut Core) -> Result<Outcome, SwimError>,
    ) -> Result<(), SwimError> {
        self.check_ready()?;
        let mut result = Ok(());
        self.apply(|core| {
            operation(core).unwrap_or_else(|err| {
                result = Err(err);
                Outcome::default()
            })
        });
        result
    }

    fn spawn(&self, stop: &CancellationToken, task: impl Future<Output = ()> + Send + 'static) {
        tokio::spawn(stop.clone().run_until_cancelled_owned(task));
    }

    pub(super) fn is_destroyed(&self) -> bool {
        self.destroyed.is_cancelled()
    }

    /// Whether the node has bootstrapped and was not destroyed.
    pub fn is_ready(&self) -> bool {
        self.ready.get().is_some() && !self.is_destroyed()
    }

    fn check_ready(&self) -> Result<(), SwimError> {
        if self.is_ready() {
            Ok(())
        } else {
            Err(SwimError::NotBootstrapped)
        }
    }

    /// Joins the cluster that any of `hosts` belongs to, and starts gossiping. If this node is the only host,
    /// it starts a cluster. May be repeated after an error.
    pub async fn bootstrap(
        self: &Arc<Self>,
        hosts: Vec<String>,
        max_join_duration: Duration,
    ) -> Result<(), SwimError> {
        lock(&self.hosts).clone_from(&hosts);
        tokio::select! {
            joined = self.join(&hosts, max_join_duration) => joined?,
            () = self.destroyed.cancelled() => return Err(SwimError::Destroyed),
        }
        if self.ready.set(Instant::now()).is_ok() {
            self.start_gossip();
            self.spawn(&self.destroyed, self.clone().heal_loop());
        }
        Ok(())
    }

    /// Stops all activity. Others are not told and will find out by themselves; see [`Node::self_evict`].
    pub fn destroy(&self) {
        self.destroyed.cancel();
        self.core().stop();
    }

    /// Leaves the cluster: declares itself faulty and tells some members right away. Wait for the news to
    /// spread before calling [`Node::destroy`].
    pub async fn self_evict(self: &Arc<Self>) -> Result<(), SwimError> {
        self.check_ready()?;
        if self.evicted.swap(true, Ordering::SeqCst) {
            return Err(SwimError::SelfEvictionInProgress);
        }
        tracing::info!(address = %self.address, "leaving the membership");
        self.apply(|core| core.set_local_status(Status::Faulty));
        let targets = {
            let core = self.core();
            let share = core.pingable_count() as f64 * self.options.self_evict_ping_ratio;
            let count = core.max_propagations().min(share.ceil() as usize);
            core.random_pingable(count, None)
        };
        let mut pings = JoinSet::new();
        for target in targets {
            let node = self.clone();
            pings.spawn(async move { node.send_ping(&target).await.is_ok() });
        }
        pings.join_all().await;
        Ok(())
    }

    /// A value that changes whenever a reachable member may have appeared, changed or disappeared.
    pub fn changes(&self) -> watch::Receiver<()> {
        self.reachable_changed.subscribe()
    }

    pub fn checksum(&self) -> u32 {
        self.core().checksum()
    }

    /// Everything known about the cluster, sorted by address, including members that are gone.
    pub fn members(&self) -> Vec<Member> {
        self.core().sorted_members()
    }

    /// The members that are alive or suspected not to be.
    pub fn reachable_members(&self) -> Vec<Member> {
        let core = self.core();
        let members = core.members().filter(|m| m.status.is_reachable());
        members.cloned().collect()
    }

    /// Sets a label of this node, which all members get to see.
    pub fn set_label(&self, key: &str, value: &str) -> Result<(), SwimError> {
        self.try_apply(|core| core.set_local_label(key, value))
    }

    pub fn remove_label(&self, key: &str) -> Result<(), SwimError> {
        self.try_apply(|core| core.remove_local_label(key))
    }

    async fn timer_loop(self: Arc<Self>) {
        loop {
            let next = self.core().next_timer();
            tokio::select! {
                () = self.timers_changed.notified() => {}
                () = sleep_until(next.unwrap_or_else(Instant::now)), if next.is_some() => {
                    self.apply(|core| core.expire(Instant::now()));
                }
            }
        }
    }

    fn start_gossip(self: &Arc<Self>) {
        let mut gossip = lock(&self.gossip);
        if gossip.is_none() {
            let stop = self.destroyed.child_token();
            self.spawn(&stop, self.clone().gossip_loop());
            *gossip = Some(stop);
        }
    }

    /// Returns whether it was running.
    fn stop_gossip(&self) -> bool {
        match lock(&self.gossip).take() {
            Some(stop) => {
                stop.cancel();
                true
            }
            None => false,
        }
    }

    async fn gossip_loop(self: Arc<Self>) {
        let min = self.options.min_protocol_period;
        // Nodes that start together should not ping together.
        sleep(rand::random_range(Duration::ZERO..=min)).await;
        // Durations of recent periods. The protocol slows down when answers take long.
        let mut recent = [min; 10];
        let mut period = 0;
        loop {
            let start = Instant::now();
            self.protocol_period().await;
            recent[period] = start.elapsed();
            period = (period + 1) % recent.len();
            let mut sorted = recent;
            sorted.sort_unstable();
            sleep(min.max(sorted[sorted.len() / 2] * 2)).await;
        }
    }

    /// Pings the next member, and suspects it if it cannot be reached through others either.
    async fn protocol_period(self: &Arc<Self>) {
        let Ok(_pinging) = self.pinging.try_lock() else {
            tracing::warn!("a ping is already in progress");
            return;
        };
        let Some(member) = self.core().next_pingable() else {
            return;
        };
        let target = member.address;
        let err = match self.send_ping(&target).await {
            Ok(response) => {
                self.apply(|core| core.update(response.changes));
                return;
            }
            Err(err) => err,
        };
        tracing::info!(%target, %err, "membership ping failed, asking others");

        let size = self.options.ping_req_size;
        let peers = self.core().random_pingable(size, Some(&target));
        let mut requests = JoinSet::new();
        for peer in peers {
            let (node, target) = (self.clone(), target.clone());
            requests.spawn(async move { node.send_ping_req(&peer, target).await });
        }
        let mut errors = 0;
        while let Some(result) = requests.join_next().await {
            match result {
                Ok(Ok(true)) => {
                    // The other answers may still bring changes.
                    requests.detach_all();
                    return;
                }
                Ok(Ok(false)) => {}
                _ => errors += 1,
            }
        }
        if errors == size {
            tracing::warn!(%target, "cannot tell whether a member is reachable");
            return;
        }
        tracing::info!(%target, "membership ping target is unreachable");
        self.apply(|core| core.declare(&target, member.incarnation, Status::Suspect));
    }

    pub(super) async fn call<Res: DeserializeOwned>(
        &self,
        target: &str,
        method: &str,
        request: &impl Serialize,
        timeout: Duration,
    ) -> Result<Res, SwimError> {
        let call = self
            .channel
            .call_json(target, SERVICE, method, request, timeout);
        Ok(call.await?)
    }

    async fn send_ping(&self, target: &str) -> Result<Ping, SwimError> {
        let changes = self.core().pending_changes();
        let response = self
            .send_ping_with(target, changes.clone(), self.options.ping_timeout)
            .await?;
        self.core().delivered(&changes);
        Ok(response)
    }

    pub(super) async fn send_ping_with(
        &self,
        target: &str,
        changes: Vec<Change>,
        timeout: Duration,
    ) -> Result<Ping, SwimError> {
        let request = self.ping(changes, self.app.clone());
        self.call(target, "/protocol/ping", &request, timeout).await
    }

    fn ping(&self, changes: Vec<Change>, app: String) -> Ping {
        let core = self.core();
        Ping {
            changes,
            checksum: core.checksum(),
            source: self.address.clone(),
            source_incarnation: core.local().incarnation,
            app,
        }
    }

    /// Asks `peer` to ping `target` and returns whether that worked.
    async fn send_ping_req(&self, peer: &str, target: String) -> Result<bool, SwimError> {
        let request = {
            let core = self.core();
            PingReq {
                source: self.address.clone(),
                source_incarnation: core.local().incarnation,
                target,
                checksum: core.checksum(),
                changes: core.pending_changes(),
                app: self.app.clone(),
            }
        };
        let timeout = self.options.ping_req_timeout;
        let result: Result<PingRes, _> = self
            .call(peer, "/protocol/ping-req", &request, timeout)
            .await;
        match result {
            Ok(response) => {
                // Go counts the transmission if the call failed instead. That is taken for a mistake there;
                // it only affects how often a change is repeated.
                self.core().delivered(&request.changes);
                self.apply(|core| core.update(response.changes));
                Ok(response.ok)
            }
            Err(err) => Err(err),
        }
    }

    fn register_handlers(self: &Arc<Self>) {
        self.handle("/protocol/join", async |node, request: Join| {
            node.handle_join(&request)
        });
        self.handle("/protocol/ping", async |node, request: Ping| {
            node.handle_ping(request)
        });
        self.handle("/protocol/ping-req", async |node, request: PingReq| {
            node.handle_ping_req(request).await
        });
        self.handle("/health", async |_, _: Value| Ok(Value::Null));
        self.handle("/admin/stats", async |node, _: Value| Ok(node.stats()));
        self.handle("/admin/lookup", async |node, request: Lookup| {
            let ring = node.ring();
            let dest = ring.lookup(&request.key);
            dest.map(|dest| json!({"dest": dest}))
                .ok_or_else(|| "could not find destination for key".to_owned())
        });
        for method in ["/admin/tick", "/admin/gossip/tick"] {
            self.handle(method, async |node, _: Value| {
                node.protocol_period().await;
                Ok(Ping {
                    checksum: node.checksum(),
                    ..Ping::default()
                })
            });
        }
        self.handle("/admin/gossip", async |node, _: Value| {
            if !node.stop_gossip() {
                node.start_gossip();
            }
            Ok(json!({}))
        });
        self.handle("/admin/gossip/start", async |node, _: Value| {
            node.start_gossip();
            Ok(json!({}))
        });
        self.handle("/admin/gossip/stop", async |node, _: Value| {
            node.stop_gossip();
            Ok(json!({}))
        });
        self.handle("/admin/healpartition/disco", async |node, _: Value| {
            Ok(json!({"targets": node.heal().await, "error": ""}))
        });
        self.handle("/admin/member/leave", async |node, _: Value| {
            node.apply(|core| core.set_local_status(Status::Leave));
            Ok(json!({"status": "ok"}))
        });
        self.handle("/admin/member/join", async |node, _: Value| {
            node.apply(|core| core.set_local_status(Status::Alive));
            Ok(json!({"status": "rejoined"}))
        });
        self.handle("/admin/reap", async |node, _: Value| {
            for member in node.members() {
                if member.status == Status::Faulty {
                    let (address, incarnation) = (&member.address, member.incarnation);
                    node.apply(|core| core.declare(address, incarnation, Status::Tombstone));
                }
            }
            Ok(json!({"status": "ok"}))
        });
        for method in ["/admin/debugSet", "/admin/debugClear"] {
            self.handle(method, async |_, _: Value| {
                Err::<Value, _>("handler not implemented".to_owned())
            });
        }
    }

    /// Registers a handler that does not keep the node alive.
    fn handle<Req, Res, F, Fut>(self: &Arc<Self>, method: &str, handler: F)
    where
        F: Fn(Arc<Self>, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Res, String>> + Send + 'static,
        Req: DeserializeOwned + Send + 'static,
        Res: Serialize + Send + 'static,
    {
        let node: Weak<Self> = Arc::downgrade(self);
        let handler = Arc::new(handler);
        self.channel
            .register_json(SERVICE, method, move |request: Req| {
                let (node, handler) = (node.upgrade(), handler.clone());
                async move {
                    match node {
                        Some(node) => handler(node, request).await,
                        None => Err("node is destroyed".to_owned()),
                    }
                }
            });
    }

    fn handle_join(&self, request: &Join) -> Result<Joined, String> {
        if request.source == self.address {
            return Err(format!(
                "A node tried joining a cluster by attempting to join itself. The node ,{}, must join someone else.",
                request.source
            ));
        }
        if request.app != self.app {
            return Err(format!(
                "A node tried joining a different app cluster. The expected app, {}, did not match the actual app ,{}",
                self.app, request.app
            ));
        }
        let core = self.core();
        Ok(Joined {
            app: self.app.clone(),
            coordinator: self.address.clone(),
            membership: core.membership(),
            checksum: core.checksum(),
        })
    }

    fn check_peer(&self, app: &str, source: &str) -> Result<(), String> {
        if self.ready.get().is_none() {
            return Err("node is not ready to handle requests".to_owned());
        }
        // Old versions of ringpop do not send a name.
        if !app.is_empty() && app != self.app {
            tracing::warn!(app, source, "rejected a ping from another ringpop app");
            return Err("Pinged ringpop has a different app name".to_owned());
        }
        Ok(())
    }

    fn handle_ping(self: &Arc<Self>, request: Ping) -> Result<Ping, String> {
        self.check_peer(&request.app, &request.source)?;
        self.apply(|core| core.update(request.changes));
        let (changes, full_sync) = self.core().changes_for(
            &request.source,
            request.source_incarnation,
            request.checksum,
        );
        if full_sync {
            self.start_reverse_full_sync(request.source);
        }
        Ok(self.ping(changes, String::new()))
    }

    /// The sender of a ping learns our whole view from the response. Fetches its view in turn.
    fn start_reverse_full_sync(self: &Arc<Self>, source: String) {
        let Ok(permit) = self.reverse_full_syncs.clone().try_acquire_owned() else {
            tracing::info!(remote = %source, "too many reverse full syncs, skipping one");
            return;
        };
        let node = self.clone();
        self.spawn(&self.destroyed, async move {
            let _permit = permit;
            match node.send_join(&source).await {
                Ok(joined) => node.apply(|core| core.update(joined.membership)),
                Err(err) => tracing::warn!(remote = %source, %err, "reverse full sync failed"),
            }
        });
    }

    async fn handle_ping_req(&self, request: PingReq) -> Result<PingRes, String> {
        self.check_peer(&request.app, &request.source)?;
        self.apply(|core| core.update(request.changes));
        let ok = match self.send_ping(&request.target).await {
            Ok(response) => {
                self.apply(|core| core.update(response.changes));
                true
            }
            Err(_) => false,
        };
        let (changes, _) = self.core().changes_for(
            &request.source,
            request.source_incarnation,
            request.checksum,
        );
        Ok(PingRes {
            ok,
            target: request.target,
            changes,
        })
    }

    /// Ringpop's own ring, with every reachable member. Only administrators ask for it.
    fn ring(&self) -> HashRing {
        let servers = self.reachable_members().into_iter().map(|member| Server {
            identity: member.identity().to_owned(),
            address: member.address,
        });
        HashRing::with_identities(servers, REPLICA_POINTS)
    }

    /// Unlike Go's, leaves out memory use and protocol timing.
    fn stats(&self) -> Value {
        let ring = self.ring();
        let servers: Vec<_> = ring.servers().iter().map(|s| &s.address).collect();
        let (checksum, members) = {
            let core = self.core();
            (core.checksum(), core.sorted_members())
        };
        let uptime = self.ready.get().map_or(Duration::ZERO, Instant::elapsed);
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |now| now.as_secs());
        json!({
            "hooks": null,
            "membership": {"checksum": checksum, "members": members},
            "process": {"pid": std::process::id()},
            "ring": {
                "servers": servers,
                "checksum": ring.checksum(),
                "checksums": {"replica": ring.replica_checksum()},
            },
            "version": env!("CARGO_PKG_VERSION"),
            "timestamp": timestamp,
            "uptime": u64::try_from(uptime.as_nanos()).unwrap_or(u64::MAX),
            "tchannelVersion": "2",
        })
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Lookup {
    key: String,
}
