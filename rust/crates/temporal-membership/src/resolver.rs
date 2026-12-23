use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{
    sync::{Notify, mpsc},
    time::{Instant, MissedTickBehavior, interval_at, sleep},
};
use tokio_util::sync::CancellationToken;

use crate::{
    HostInfo, ServiceName,
    gradual::{Nanos, Presence, filter_by_time, key_hash},
    hashring::HashRing,
    host_info::{SERVICE_NAME, SERVICE_PORT},
    monitor::with_port,
    swim::Node,
};

/// How often the view is refreshed without a reason, in case a notification was missed.
const REFRESH_INTERVAL: Duration = Duration::from_secs(10);
/// Refreshes that were merely requested keep this distance from the last change.
const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(4);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ResolverError {
    /// Callers should answer with an `Unavailable` status, as Go does.
    #[error("Not enough hosts to serve the request")]
    InsufficientHosts,
    #[error("listener already exist for the service")]
    ListenerAlreadyExists,
}

/// How the hosts of a service changed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChangedEvent {
    pub added: Vec<HostInfo>,
    pub removed: Vec<HostInfo>,
    /// Hosts with different labels, for example because they are draining.
    pub changed: Vec<HostInfo>,
}

impl ChangedEvent {
    fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.changed.is_empty()
    }
}

/// Finds the hosts of one service.
pub trait ServiceResolver: Send + Sync {
    /// Returns the host that owns a key at this moment.
    fn lookup(&self, key: &str) -> Result<HostInfo, ResolverError>;

    /// Returns up to `n` hosts for a key, starting with its owner.
    fn lookup_n(&self, key: &str, n: usize) -> Vec<HostInfo>;

    /// Sends an event whenever hosts change. Events are dropped while the channel is full.
    fn add_listener(
        &self,
        name: &str,
        listener: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError>;

    fn remove_listener(&self, name: &str);

    fn members(&self) -> Vec<HostInfo>;

    /// Returns the hosts that are not draining.
    fn available_members(&self) -> Vec<HostInfo>;

    fn member_count(&self) -> usize {
        self.members().len()
    }

    fn available_member_count(&self) -> usize {
        self.available_members().len()
    }

    /// Asks for a refresh soon, for example because a host turned out not to own a key.
    fn request_refresh(&self);

    /// Returns the next time at which `lookup_n(key, n)` may change without an event, because a host is
    /// joining or leaving gradually. Callers that depend on owning a key should check again then.
    fn next_lookup_change(&self, key: &str, n: usize) -> Option<SystemTime>;
}

/// Resolves a service from the labels that hosts gossip about themselves.
pub struct RingpopResolver {
    service: ServiceName,
    /// Assumed for hosts that do not tell their port.
    default_port: u16,
    replica_points: u32,
    view: RwLock<Arc<View>>,
    /// Held during a refresh.
    refresh: Mutex<Refresh>,
    requested: Notify,
    listeners: Mutex<HashMap<String, mpsc::Sender<Arc<ChangedEvent>>>>,
}

#[derive(Default)]
struct Refresh {
    stopped: bool,
    last_change: Option<Instant>,
    /// When a scheduled join or leave takes effect.
    next: Option<Nanos>,
}

/// The hosts at one point in time.
#[derive(Default)]
pub(crate) struct View {
    ring: Arc<HashRing>,
    hosts: HashMap<String, HostInfo>,
    /// Hosts that are joining or leaving. The others are present for all keys.
    presence: HashMap<String, Presence>,
}

impl View {
    pub(crate) fn new(
        hosts: Vec<(HostInfo, Presence)>,
        replica_points: u32,
        previous: &Self,
    ) -> Self {
        let mut view = Self::default();
        for (host, presence) in hosts {
            let address = host.address().to_owned();
            if presence != Presence::default() {
                view.presence.insert(address.clone(), presence);
            }
            view.hosts.insert(address, host);
        }
        view.ring = if view.hosts.len() == previous.hosts.len()
            && view.hosts.keys().all(|a| previous.hosts.contains_key(a))
        {
            previous.ring.clone()
        } else {
            Arc::new(HashRing::new(view.hosts.keys().cloned(), replica_points))
        };
        view
    }

    fn changes_since(&self, previous: &Self) -> ChangedEvent {
        let mut event = ChangedEvent::default();
        for (address, host) in &self.hosts {
            match previous.hosts.get(address) {
                None => event.added.push(host.clone()),
                Some(old) if old.labels_checksum() != host.labels_checksum() => {
                    event.changed.push(host.clone());
                }
                Some(_) => {}
            }
        }
        let removed = previous
            .hosts
            .iter()
            .filter(|(address, _)| !self.hosts.contains_key(*address));
        event.removed = removed.map(|(_, host)| host.clone()).collect();
        event
    }

    pub(crate) fn lookup_n(&self, key: &str, n: usize, now: Nanos) -> Vec<HostInfo> {
        let hash = key_hash(key);
        let addresses = self.ring.lookup_n(key, n, |address| {
            self.presence
                .get(address)
                .is_none_or(|p| p.present(hash, now))
        });
        let hosts = addresses.into_iter().filter_map(|a| self.hosts.get(a));
        hosts.cloned().collect()
    }

    pub(crate) fn next_lookup_change(&self, key: &str, n: usize, now: Nanos) -> Option<Nanos> {
        let hash = key_hash(key);
        let mut next: Option<Nanos> = None;
        // The result depends on the hosts visited before the lookup ends, and on no others.
        self.ring.lookup_n(key, n, |address| {
            let Some(presence) = self.presence.get(address) else {
                return true;
            };
            if let Some(switch) = presence.next_switch(hash, now) {
                next = Some(next.map_or(switch, |next| next.min(switch)));
            }
            presence.present(hash, now)
        });
        next
    }
}

pub(crate) fn unix_nanos(time: SystemTime) -> Nanos {
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => after.as_nanos() as Nanos,
        Err(before) => -(before.duration().as_nanos() as Nanos),
    }
}

fn now() -> Nanos {
    unix_nanos(SystemTime::now())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RingpopResolver {
    pub(crate) fn new(service: ServiceName, default_port: u16, replica_points: u32) -> Self {
        Self {
            service,
            default_port,
            replica_points,
            view: RwLock::default(),
            refresh: Mutex::default(),
            requested: Notify::new(),
            listeners: Mutex::default(),
        }
    }

    fn view(&self) -> Arc<View> {
        let view = self.view.read().unwrap_or_else(PoisonError::into_inner);
        view.clone()
    }

    fn set_view(&self, view: View) {
        *self.view.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(view);
    }

    /// Forgets all hosts and listeners. Nothing is reported from then on.
    pub(crate) fn stop(&self) {
        {
            let mut refresh = lock(&self.refresh);
            refresh.stopped = true;
            self.set_view(View::default());
        }
        lock(&self.listeners).clear();
    }

    /// Loads the hosts and keeps them up to date until `stop` is cancelled.
    pub(crate) fn start(self: &Arc<Self>, node: Arc<Node>, stop: CancellationToken) {
        let mut changes = node.changes();
        self.refresh(&node);
        let resolver = self.clone();
        tokio::spawn(async move {
            let mut ticker = interval_at(Instant::now() + REFRESH_INTERVAL, REFRESH_INTERVAL);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                let next = lock(&resolver.refresh).next;
                let until_next = next.map(|next| {
                    let nanos = u64::try_from((next - now()).max(0)).unwrap_or(u64::MAX);
                    Duration::from_nanos(nanos)
                });
                tokio::select! {
                    () = stop.cancelled() => break,
                    Ok(()) = changes.changed() => resolver.refresh(&node),
                    () = sleep(until_next.unwrap_or_default()), if next.is_some() => {
                        resolver.refresh(&node);
                    }
                    () = resolver.requested.notified() => resolver.refresh_lazily(&node),
                    _ = ticker.tick() => resolver.refresh_lazily(&node),
                }
            }
            resolver.stop();
        });
    }

    fn refresh_lazily(&self, node: &Node) {
        let last_change = lock(&self.refresh).last_change;
        if last_change.is_none_or(|last| last.elapsed() >= MIN_REFRESH_INTERVAL) {
            self.refresh(node);
        }
    }

    fn refresh(&self, node: &Node) {
        let event = {
            let mut refresh = lock(&self.refresh);
            if refresh.stopped {
                return;
            }
            let Some(hosts) = self.reachable_hosts(node) else {
                // Keep what we have.
                refresh.next = None;
                return;
            };
            let (hosts, next) = filter_by_time(hosts, now());
            refresh.next = next;
            let previous = self.view();
            let view = View::new(hosts, self.replica_points, &previous);
            let event = view.changes_since(&previous);
            // Even without an event, a window may have ended.
            if !event.is_empty() {
                refresh.last_change = Some(Instant::now());
                let mut hosts: Vec<_> = view.hosts.keys().collect();
                hosts.sort_unstable();
                tracing::info!(service = %self.service, ?hosts, "current reachable members");
            }
            self.set_view(view);
            event
        };
        if event.is_empty() {
            return;
        }
        let event = Arc::new(event);
        for (name, listener) in lock(&self.listeners).iter() {
            if listener.try_send(event.clone()).is_err() {
                tracing::error!(%name, "membership listener is full or gone, dropping an event");
            }
        }
    }

    /// The hosts that say they run the service. Like Go, fails altogether if one of them makes no sense.
    fn reachable_hosts(&self, node: &Node) -> Option<Vec<HostInfo>> {
        let members = node.reachable_members().into_iter().filter(|member| {
            let service = member.labels.get(SERVICE_NAME);
            service.is_some_and(|service| service == self.service.as_str())
        });
        members
            .map(|member| {
                let port = match member.labels.get(SERVICE_PORT) {
                    Some(port) => port.parse().ok(),
                    None => Some(i64::from(self.default_port)),
                };
                let address = port.and_then(|port| with_port(&member.address, port));
                if address.is_none() {
                    tracing::error!(
                        ?member,
                        "cannot refresh the ring, a member has a bad address"
                    );
                }
                Some(HostInfo::new(address?, member.labels))
            })
            .collect()
    }
}

impl ServiceResolver for RingpopResolver {
    fn lookup(&self, key: &str) -> Result<HostInfo, ResolverError> {
        let host = self.lookup_n(key, 1).pop();
        host.ok_or(ResolverError::InsufficientHosts)
    }

    fn lookup_n(&self, key: &str, n: usize) -> Vec<HostInfo> {
        let hosts = self.view().lookup_n(key, n, now());
        if hosts.is_empty() && n > 0 {
            self.request_refresh();
        }
        hosts
    }

    fn add_listener(
        &self,
        name: &str,
        listener: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError> {
        match lock(&self.listeners).entry(name.to_owned()) {
            Entry::Occupied(_) => Err(ResolverError::ListenerAlreadyExists),
            Entry::Vacant(entry) => {
                entry.insert(listener);
                Ok(())
            }
        }
    }

    fn remove_listener(&self, name: &str) {
        lock(&self.listeners).remove(name);
    }

    fn members(&self) -> Vec<HostInfo> {
        self.view().hosts.values().cloned().collect()
    }

    fn available_members(&self) -> Vec<HostInfo> {
        let mut members = self.members();
        members.retain(|host| !host.is_draining());
        members
    }

    fn request_refresh(&self) {
        self.requested.notify_one();
    }

    fn next_lookup_change(&self, key: &str, n: usize) -> Option<SystemTime> {
        let next = self.view().next_lookup_change(key, n, now())?;
        Some(UNIX_EPOCH + Duration::from_nanos(u64::try_from(next).ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gradual::{SECOND, START_AT, START_WINDOW, STOP_AT, STOP_WINDOW};

    const START: Nanos = 1_700_000_000;

    fn host(address: &str, labels: &[(&str, Nanos)]) -> HostInfo {
        let labels = labels.iter().map(|(k, v)| ((*k).into(), v.to_string()));
        HostInfo::new(address, labels.collect())
    }

    fn view(hosts: Vec<HostInfo>, now: Nanos) -> View {
        View::new(filter_by_time(hosts, now).0, 100, &View::default())
    }

    fn owners(view: &View, now: Nanos) -> Vec<Option<String>> {
        (0..20_000)
            .map(|key| {
                let hosts = view.lookup_n(&key.to_string(), 1, now);
                hosts.first().map(|host| host.address().to_owned())
            })
            .collect()
    }

    #[test]
    fn keys_move_to_a_joining_host_once_and_evenly() {
        let hosts = |labels| vec![host("a:1", &[]), host("b:1", &[]), host("c:1", labels)];
        let gradual = hosts(&[(START_AT, START), (START_WINDOW, 100)]);
        let without = owners(&view(vec![host("a:1", &[]), host("b:1", &[])], 0), 0);
        let with = owners(&view(hosts(&[]), 0), 0);
        let moving = (0..with.len()).filter(|i| with[*i] != without[*i]).count();
        assert!(moving > 5000, "{moving}");

        let view = view(gradual, START * SECOND);
        for percent in [0, 10, 50, 90, 100] {
            let now = (START + percent) * SECOND;
            let mut moved = 0;
            for (i, owner) in owners(&view, now).iter().enumerate() {
                if with[i] == without[i] {
                    assert_eq!(*owner, with[i]);
                } else if *owner == with[i] {
                    moved += 1;
                } else {
                    assert_eq!(*owner, without[i]);
                }
            }
            let expected = moving as f64 * percent as f64 / 100.0;
            assert!(
                (moved as f64 - expected).abs() < moving as f64 * 0.03,
                "{moved} of {moving} at {percent}%"
            );
        }
    }

    #[test]
    fn next_lookup_change_is_exact() {
        let hosts = vec![
            host("a:1", &[]),
            host("b:1", &[(STOP_AT, START), (STOP_WINDOW, 60)]),
            host("c:1", &[(START_AT, START), (START_WINDOW, 60)]),
        ];
        let view = view(hosts, START * SECOND);
        let mut changes = 0;
        for key in 0..500 {
            let key = key.to_string();
            for n in [1, 2] {
                let mut now = START * SECOND;
                let mut result = view.lookup_n(&key, n, now);
                while let Some(next) = view.next_lookup_change(&key, n, now) {
                    assert!(next > now);
                    assert_eq!(view.lookup_n(&key, n, next - 1), result);
                    now = next;
                    let after = view.lookup_n(&key, n, now);
                    changes += usize::from(after != result);
                    result = after;
                }
                let end = (START + 60) * SECOND;
                assert_eq!(view.lookup_n(&key, n, end), result);
            }
        }
        assert!(changes > 500, "{changes}");
    }

    #[test]
    fn everyone_leaving_leaves_nobody() {
        let labels = [(STOP_AT, START), (STOP_WINDOW, 10)];
        let hosts = vec![host("a:1", &labels), host("b:1", &labels)];
        let view = view(hosts, START * SECOND);
        assert!(
            owners(&view, START * SECOND)
                .iter()
                .all(|owner| owner.is_some())
        );
        let end = (START + 10) * SECOND;
        assert!(owners(&view, end).iter().all(|owner| owner.is_none()));
    }

    #[test]
    fn compares_hosts_by_address_and_labels() {
        let before = view(
            vec![host("a:1", &[]), host("b:1", &[]), host("c:1", &[])],
            0,
        );
        let changed = host("b:1", &[("draining", 1)]);
        let hosts = vec![host("a:1", &[]), changed.clone(), host("d:1", &[])];
        let after = View::new(filter_by_time(hosts, 0).0, 100, &before);
        assert!(changed.is_draining());
        assert_eq!(
            after.changes_since(&before),
            ChangedEvent {
                added: vec![host("d:1", &[])],
                removed: vec![host("c:1", &[])],
                changed: vec![changed],
            }
        );
        assert!(after.changes_since(&after).is_empty());
    }
}
