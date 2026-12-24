//! The connections to the hosts of a service.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use temporal_common::go;
use temporal_dynamicconfig::{Global, Property};
use temporal_membership::{ChangedEvent, ServiceResolver};
use temporal_rpc::client::Connection;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tonic::Status;
use uuid::Uuid;

/// How often connections to departed hosts are looked for.
const CHECK_INTERVAL: Duration = Duration::from_secs(30);

/// Connects to an address.
pub type Connect = Arc<dyn Fn(&str) -> Result<Connection, String> + Send + Sync>;

/// Keeps one connection to each address, and closes those to hosts that left some time ago.
pub(crate) struct ConnectionPool {
    shared: Arc<Shared>,
    listener: Listener,
}

struct Shared {
    connect: Connect,
    resolver: Arc<dyn ServiceResolver>,
    close_delay: Property<go::Duration, Global>,
    connections: Mutex<Connections>,
}

#[derive(Default)]
struct Connections {
    closed: bool,
    by_address: HashMap<String, Connection>,
}

impl ConnectionPool {
    /// Must run inside a Tokio runtime.
    pub fn new(
        connect: Connect,
        resolver: Arc<dyn ServiceResolver>,
        close_delay: Property<go::Duration, Global>,
    ) -> Self {
        let shared = Arc::new(Shared {
            connect,
            resolver: resolver.clone(),
            close_delay,
            connections: Mutex::default(),
        });
        let listener = Listener::new("connectionPool", resolver, |events| {
            watch(shared.clone(), events)
        });
        Self { shared, listener }
    }

    pub fn get(&self, address: &str) -> Result<Connection, Status> {
        let mut connections = self.shared.lock();
        if let Some(connection) = connections.by_address.get(address)
            && !connection.is_closed()
        {
            return Ok(connection.clone());
        }
        let connection = (self.shared.connect)(address).map_err(Status::unavailable)?;
        if connections.closed {
            // Requests fail like those on other connections of the pool.
            connection.close();
        } else {
            connections
                .by_address
                .insert(address.to_owned(), connection.clone());
        }
        Ok(connection)
    }

    /// The addresses of all hosts.
    pub fn members(&self) -> Vec<String> {
        let members = self.shared.resolver.members();
        members.iter().map(|h| h.address().to_owned()).collect()
    }

    pub fn close(&self) {
        self.listener.stop();
        let connections = {
            let mut connections = self.shared.lock();
            connections.closed = true;
            std::mem::take(&mut connections.by_address)
        };
        for connection in connections.values() {
            connection.close();
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Connections> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Closes the connections to hosts whose time is over, unless they are back.
    fn close_departed(&self, departures: &mut HashMap<String, Instant>) {
        if departures.is_empty() {
            return;
        }
        let members = self.resolver.members();
        let members: HashSet<_> = members.iter().map(|h| h.address()).collect();
        let now = Instant::now();
        departures.retain(|address, deadline| {
            if members.contains(address.as_str()) {
                return false;
            }
            if now < *deadline {
                return true;
            }
            if let Some(connection) = self.lock().by_address.remove(address) {
                connection.close();
            }
            false
        });
    }
}

async fn watch(shared: Arc<Shared>, mut events: mpsc::Receiver<Arc<ChangedEvent>>) {
    let mut departures = HashMap::new();
    let mut ticker = tokio::time::interval_at(Instant::now() + CHECK_INTERVAL, CHECK_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            Some(event) = events.recv() => {
                for host in &event.removed {
                    let deadline = Instant::now() + shared.close_delay.get().to_std();
                    departures.insert(host.address().to_owned(), deadline);
                }
                for host in &event.added {
                    departures.remove(host.address());
                }
            }
            _ = ticker.tick() => shared.close_departed(&mut departures),
        }
    }
}

/// A task that gets the changes of a service until this is stopped or dropped.
pub(crate) struct Listener {
    name: String,
    resolver: Arc<dyn ServiceResolver>,
    task: AbortHandle,
}

impl Listener {
    pub fn new<F>(
        name: &str,
        resolver: Arc<dyn ServiceResolver>,
        task: impl FnOnce(mpsc::Receiver<Arc<ChangedEvent>>) -> F,
    ) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let name = format!("{name}-{}", Uuid::new_v4());
        let (sender, events) = mpsc::channel(1);
        if let Err(error) = resolver.add_listener(&name, sender) {
            // The names are unique.
            tracing::error!(%error, "Failed to subscribe to membership");
        }
        let task = tokio::spawn(task(events)).abort_handle();
        Self {
            name,
            resolver,
            task,
        }
    }

    pub fn stop(&self) {
        self.task.abort();
        self.resolver.remove_listener(&self.name);
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use temporal_rpc::client::{Options, Target};

    use super::*;
    use crate::testing::Hosts;

    fn pool(hosts: &Arc<Hosts>) -> ConnectionPool {
        let connect: Connect = Arc::new(|address: &str| {
            Connection::new(Target::Host(address.to_owned()), Options::default())
        });
        let delay = Property::fixed(go::Duration::from_secs(60));
        ConnectionPool::new(connect, hosts.clone(), delay)
    }

    /// Lets the watcher run.
    async fn advance(seconds: u64) {
        for _ in 0..seconds {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn closes_connections_to_departed_hosts() {
        let hosts = Hosts::new(&["a:1", "b:1", "c:1"]);
        let pool = pool(&hosts);
        let [a, b, c] = ["a:1", "b:1", "c:1"].map(|address| pool.get(address).unwrap());
        hosts.set(&["a:1"]);
        advance(55).await;
        assert!(!b.is_closed());
        hosts.set(&["a:1", "c:1"]);
        advance(40).await;
        assert!(b.is_closed());
        assert!(!a.is_closed());
        assert!(!c.is_closed());
        // A host with this address may come back.
        assert!(!pool.get("b:1").unwrap().is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn departures_start_over() {
        let hosts = Hosts::new(&["a:1", "b:1"]);
        let pool = pool(&hosts);
        let b = pool.get("b:1").unwrap();
        hosts.set(&["a:1"]);
        advance(40).await;
        hosts.set(&["a:1", "b:1"]);
        advance(1).await;
        hosts.set(&["a:1"]);
        advance(50).await;
        assert!(!b.is_closed());
        advance(45).await;
        assert!(b.is_closed());
    }

    #[tokio::test]
    async fn replaces_closed_connections() {
        let hosts = Hosts::new(&["a:1"]);
        let pool = pool(&hosts);
        let first = pool.get("a:1").unwrap();
        first.close();
        assert!(!pool.get("a:1").unwrap().is_closed());
        assert_eq!(pool.members(), ["a:1"]);
    }

    #[tokio::test]
    async fn close() {
        let hosts = Hosts::new(&["a:1"]);
        let pool = pool(&hosts);
        let connection = pool.get("a:1").unwrap();
        assert_eq!(hosts.listeners(), 1);
        pool.close();
        pool.close();
        assert!(connection.is_closed());
        assert!(pool.get("a:1").unwrap().is_closed());
        assert_eq!(hosts.listeners(), 0);
    }
}
