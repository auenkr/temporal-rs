//! Membership that never changes. Port of `common/membership/static`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use temporal_common::farm::fingerprint32;
use tokio::sync::mpsc;

use crate::{
    ChangedEvent, HostInfo, Monitor, MonitorError, ResolverError, ServiceName, ServiceResolver,
};

/// A [`Monitor`] for hosts that are known in advance.
pub struct StaticMonitor(HashMap<ServiceName, Arc<StaticResolver>>);

impl StaticMonitor {
    pub fn new(hosts: &HashMap<ServiceName, Vec<String>>) -> Self {
        let resolvers = hosts.iter().map(|(&service, addresses)| {
            let hosts = addresses.iter();
            let resolver = StaticResolver {
                hosts: hosts
                    .map(|a| HostInfo::new(a.as_str(), Default::default()))
                    .collect(),
                listeners: Mutex::default(),
            };
            (service, Arc::new(resolver))
        });
        Self(resolvers.collect())
    }
}

#[async_trait]
impl Monitor for StaticMonitor {
    async fn start(&self) -> Result<(), MonitorError> {
        for resolver in self.0.values() {
            let event = Arc::new(ChangedEvent {
                added: resolver.hosts.clone(),
                ..Default::default()
            });
            for listener in resolver.listeners().values() {
                // Events are dropped while the channel is full.
                let _ = listener.try_send(event.clone());
            }
        }
        Ok(())
    }

    async fn stop(&self) {}

    async fn evict_self(&self) -> Result<(), MonitorError> {
        Ok(())
    }

    async fn evict_self_at(&self, _: SystemTime, _: Duration) -> Result<Duration, MonitorError> {
        Ok(Duration::ZERO)
    }

    fn resolver(&self, service: ServiceName) -> Result<Arc<dyn ServiceResolver>, MonitorError> {
        match self.0.get(&service) {
            Some(resolver) => Ok(resolver.clone()),
            None => Err(MonitorError::UnknownService),
        }
    }

    fn reachable_members(&self) -> Result<Vec<String>, MonitorError> {
        Ok(Vec::new())
    }

    async fn wait_until_initialized(&self) -> Result<(), MonitorError> {
        Ok(())
    }

    fn set_draining(&self, _: bool) -> Result<(), MonitorError> {
        Ok(())
    }

    fn approximate_max_propagation_time(&self) -> Duration {
        Duration::ZERO
    }
}

struct StaticResolver {
    hosts: Vec<HostInfo>,
    listeners: Mutex<HashMap<String, mpsc::Sender<Arc<ChangedEvent>>>>,
}

impl StaticResolver {
    fn listeners(&self) -> MutexGuard<'_, HashMap<String, mpsc::Sender<Arc<ChangedEvent>>>> {
        self.listeners.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ServiceResolver for StaticResolver {
    fn lookup(&self, key: &str) -> Result<HostInfo, ResolverError> {
        if self.hosts.is_empty() {
            return Err(ResolverError::InsufficientHosts);
        }
        let hash = fingerprint32(key.as_bytes()) as usize;
        Ok(self.hosts[hash % self.hosts.len()].clone())
    }

    /// Like Go, never more than the owner.
    fn lookup_n(&self, key: &str, _: usize) -> Vec<HostInfo> {
        self.lookup(key).into_iter().collect()
    }

    fn add_listener(
        &self,
        name: &str,
        listener: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError> {
        let mut listeners = self.listeners();
        if listeners.contains_key(name) {
            return Err(ResolverError::ListenerAlreadyExists);
        }
        listeners.insert(name.to_owned(), listener);
        Ok(())
    }

    fn remove_listener(&self, name: &str) {
        self.listeners().remove(name);
    }

    fn members(&self) -> Vec<HostInfo> {
        self.hosts.clone()
    }

    fn available_members(&self) -> Vec<HostInfo> {
        self.hosts.clone()
    }

    fn request_refresh(&self) {}

    fn next_lookup_change(&self, _: &str, _: usize) -> Option<SystemTime> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn knows_its_hosts_from_the_start() {
        let addresses: Vec<_> = (0..3).map(|i| format!("127.0.0.1:{i}")).collect();
        let hosts = HashMap::from([
            (ServiceName::Matching, addresses.clone()),
            (ServiceName::Worker, Vec::new()),
        ]);
        let monitor = StaticMonitor::new(&hosts);
        let matching = monitor.resolver(ServiceName::Matching).unwrap();
        let owners: std::collections::BTreeSet<_> = (0..100)
            .map(|i| matching.lookup(&i.to_string()).unwrap().address().to_owned())
            .collect();
        assert_eq!(owners.into_iter().collect::<Vec<_>>(), addresses);

        let (sender, mut events) = mpsc::channel(1);
        matching.add_listener("a", sender.clone()).unwrap();
        let again = matching.add_listener("a", sender);
        assert_eq!(again, Err(ResolverError::ListenerAlreadyExists));
        monitor.start().await.unwrap();
        assert_eq!(events.recv().await.unwrap().added.len(), 3);

        let worker = monitor.resolver(ServiceName::Worker).unwrap();
        assert_eq!(worker.lookup("a"), Err(ResolverError::InsufficientHosts));
        assert!(worker.lookup_n("a", 1).is_empty());
        assert!(monitor.resolver(ServiceName::History).is_err());
    }
}
