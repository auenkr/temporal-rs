//! Follows the membership ring for the shard controller (`ownership.go`).

use std::sync::Arc;

use temporal_common::error::ServiceError;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::metrics::{Handler, defs};
use temporal_membership::{HostInfo, ServiceResolver};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};
use crate::time::Duration;

const LISTENER: &str = "ShardController";

pub(super) struct Ownership {
    pub(super) resolver: Arc<dyn ServiceResolver>,
    pub(super) host: HostInfo,
    pub(super) metrics: Handler,
}

impl Ownership {
    /// Whether the ring assigns the shard to this host. The error has the owner otherwise.
    pub(super) fn verify(&self, shard_id: i32) -> Result<()> {
        let owner = self
            .resolver
            .lookup(&shard_id.to_string())
            .map_err(|error| Error::unavailable(error.to_string()))?;
        if owner.address() == self.host.address() {
            return Ok(());
        }
        Err(ServiceError::shard_ownership_lost(owner.address(), self.host.address()).into())
    }

    /// Calls `acquire` after changes of the ring and at least once in every `interval`, never twice
    /// at a time. Changes during a call lead to one more. Returns tasks that end after `stop`.
    pub(super) fn start<F: Future<Output = ()> + Send>(
        &self,
        interval: Duration,
        stop: &CancellationToken,
        acquire: impl Fn() -> F + Send + 'static,
    ) -> Result<[JoinHandle<()>; 2]> {
        let (sender, mut changes) = mpsc::channel(1);
        self.resolver
            .add_listener(LISTENER, sender)
            .map_err(|error| Error::internal(format!("Error adding listener: {error}")))?;

        let scheduled = Arc::new(Notify::new());
        let metrics = self.metrics.clone();
        let period = interval.max(Duration::MILLISECOND).to_std();
        let (stopped, schedule) = (stop.clone(), scheduled.clone());
        let events = tokio::spawn(async move {
            let mut ticker = interval_at(Instant::now() + period, period);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = stopped.cancelled() => return,
                    _ = ticker.tick() => {}
                    Some(event) = changes.recv() => {
                        defs::MEMBERSHIP_CHANGED_COUNTER.with(&metrics).record(1);
                        tracing::info!(
                            added = event.added.len(),
                            removed = event.removed.len(),
                            changed = event.changed.len(),
                            "Membership changed"
                        );
                    }
                }
                schedule.notify_one();
            }
        });

        let stopped = stop.clone();
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        let acquires = tokio::spawn(scope::background(caller, async move {
            loop {
                tokio::select! {
                    () = stopped.cancelled() => return,
                    () = scheduled.notified() => {}
                }
                acquire().await;
            }
        }));
        Ok([events, acquires])
    }

    pub(super) fn remove_listener(&self) {
        self.resolver.remove_listener(LISTENER);
    }
}
