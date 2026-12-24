//! Ownership changes with real shard contexts and a controllable membership ring.

use std::time::SystemTime;

use temporal_membership::{ChangedEvent, HostInfo, ResolverError, ServiceResolver};
use tokio::sync::mpsc;

use super::*;
use crate::shard::{Controller, ShardImplFactory, is_shard_ownership_lost};

#[derive(Default)]
struct Ring {
    owner: Mutex<Option<HostInfo>>,
    listener: Mutex<Option<mpsc::Sender<Arc<ChangedEvent>>>>,
}

impl Ring {
    fn assign(&self, address: &str) {
        *lock(&self.owner) = Some(HostInfo::new(address, Default::default()));
        if let Some(listener) = &*lock(&self.listener) {
            listener.try_send(Arc::default()).unwrap();
        }
    }
}

impl ServiceResolver for Ring {
    fn lookup(&self, _: &str) -> Result<HostInfo, ResolverError> {
        lock(&self.owner)
            .clone()
            .ok_or(ResolverError::InsufficientHosts)
    }

    fn lookup_n(&self, _: &str, n: usize) -> Vec<HostInfo> {
        self.members().into_iter().take(n).collect()
    }

    fn add_listener(
        &self,
        _: &str,
        listener: mpsc::Sender<Arc<ChangedEvent>>,
    ) -> Result<(), ResolverError> {
        assert!(lock(&self.listener).replace(listener).is_none());
        Ok(())
    }

    fn remove_listener(&self, _: &str) {
        lock(&self.listener).take();
    }

    fn members(&self) -> Vec<HostInfo> {
        lock(&self.owner).clone().into_iter().collect()
    }

    fn available_members(&self) -> Vec<HostInfo> {
        self.members()
    }

    fn request_refresh(&self) {}

    fn next_lookup_change(&self, _: &str, _: usize) -> Option<SystemTime> {
        None
    }
}

fn controller(host: &Host, ring: Arc<Ring>) -> Arc<Controller<ShardImplFactory>> {
    let mut config = host.services.config.clone();
    config.shard_linger_time_limit = Property::fixed(Duration::ZERO);
    config.acquire_shard_interval = Property::fixed(Duration::HOUR);
    Controller::new(
        config,
        ShardImplFactory::new(host.services.clone()),
        ring,
        HostInfo::new("local", Default::default()),
        &host.services.metrics,
    )
}

#[tokio::test(start_paused = true)]
async fn membership_events_acquire_then_release_shards() {
    let host = Host::new().await;
    let ring = Arc::new(Ring::default());
    let controller = controller(&host, ring.clone());
    let count = controller.shard_count();
    assert_eq!(*count.borrow(), None);
    controller.stop().await;
    controller.start().unwrap();
    controller.start().unwrap();
    ring.assign("local");
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        controller.initial_shards_acquired(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(*count.borrow(), Some(4));
    let mut ids: Vec<_> = host
        .engines
        .all()
        .iter()
        .map(|engine| engine.shard_id)
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3, 4]);
    let shard = controller.shard(SHARD).unwrap();
    assert!(Arc::ptr_eq(&shard, &controller.shard(SHARD).unwrap()));
    assert!(controller.shard(0).is_err());
    assert!(controller.shard(5).is_err());

    ring.assign("remote");
    eventually("release shards", || *count.borrow() == Some(0)).await;
    stopped(&shard).await;
    let Err(error) = controller.shard(SHARD) else {
        panic!("created a shard assigned to a different host");
    };
    assert!(is_shard_ownership_lost(&error));
    controller.stop().await;
    controller.stop().await;
    controller.start().unwrap();
    assert!(lock(&ring.listener).is_none());
}

#[tokio::test(start_paused = true)]
async fn empty_ring_does_not_signal_readiness_and_shutdown_wakes_waiters() {
    let host = Host::new().await;
    let ring = Arc::new(Ring::default());
    let controller = controller(&host, ring.clone());
    controller.start().unwrap();
    controller.acquire_shards().await;
    assert_eq!(*controller.shard_count().borrow(), Some(0));
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            controller.initial_shards_acquired(),
        )
        .await
        .is_err()
    );
    controller.stop().await;
    assert!(controller.initial_shards_acquired().await.is_err());
    ring.assign("local");
    assert!(controller.shard(SHARD).is_err());
}
