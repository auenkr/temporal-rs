//! Flow control: decides when a task may be dispatched. Port of `go/service/matching/fc`.
//!
//! A task has up to [`MAX_LIMITERS`] limiters: rate limits that this process enforces on its own,
//! and concurrency limits whose slots the concurrency service hands out. [`Readiness`] caches what
//! this process knows about each limiter and calls back when a blocked task may be ready. A [`Tx`]
//! takes one task through check, reserve and commit.

mod cleanup;
pub mod client;
mod concurrency;
mod local;
mod readiness;
#[cfg(test)]
mod tests;
mod tx;

use std::sync::Arc;

use temporal_dynamicconfig::keys::{BatcherOptions, CleanupOptions};
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
use temporal_proto::temporal::server::api::taskqueue::v1::SlotOwner;

use crate::error::Error;
use crate::limiter::Params;

pub use readiness::Readiness;
#[cfg(test)]
pub(crate) use tests::local_only;
pub use tx::Tx;

/// The most limiters a task can have. More than that are ignored.
pub const MAX_LIMITERS: usize = 3;

/// One limiter of a task, within the namespace of the task.
#[derive(Debug, Clone, PartialEq)]
pub struct Limiter {
    pub key: Arc<str>,
    pub config: LimiterConfig,
    pub config_version: i64,
}

/// The type of a limiter with its configuration.
#[derive(Debug, Clone, PartialEq)]
pub enum LimiterConfig {
    /// The limit is sent to the concurrency service, if it is known here.
    Concurrency(Option<ConcurrencyLimit>),
    LocalRate(Params),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum LimiterKind {
    Concurrency,
    LocalRate,
}

impl Limiter {
    fn kind(&self) -> LimiterKind {
        match self.config {
            LimiterConfig::Concurrency(_) => LimiterKind::Concurrency,
            LimiterConfig::LocalRate(_) => LimiterKind::LocalRate,
        }
    }

    /// Whether both are the same limiter, possibly with different configurations.
    pub fn is_same(&self, other: &Self) -> bool {
        self.kind() == other.kind() && self.key == other.key
    }
}

/// What flow control needs to know about a task.
pub trait FlowControlled {
    fn limiters(&self) -> &[Limiter];
    /// The priority key, and the create time in unix milliseconds.
    fn priority_and_age(&self) -> (i32, i64);
    /// Recorded with the concurrency slots of the task, to find the holder of a slot.
    fn slot_owner(&self) -> Option<SlotOwner>;
}

/// Something that waits for limiters. It is identified by its address.
pub trait OnReady: Send + Sync {
    /// A limiter may admit a task now. The caller holds no locks of flow control.
    fn on_ready(&self);
}

pub type Callback = Arc<dyn OnReady>;

/// Why a task is not ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CheckError {
    #[error("blocked by concurrency limit")]
    ConcurrencyBlocked,
    #[error("blocked by local limiter")]
    LocalLimiterBlocked,
    /// The steps of a transaction were called in the wrong order.
    #[error("invalid fc tx state")]
    InvalidState,
}

impl From<CheckError> for Error {
    fn from(error: CheckError) -> Self {
        match error {
            CheckError::InvalidState => Self::internal(error.to_string()),
            _ => Self::failed_precondition(error.to_string()),
        }
    }
}

/// Orders the waiters of a limiter within a namespace, by priority key and then by age. The
/// smallest value goes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct WakePriority(i64);

impl WakePriority {
    const SIGNIFICANT_MILLIS: i64 = 60_000;

    fn new(priority: i32, create_time_millis: i64) -> Self {
        // The priority has 8 bits above the 48 bits of the time.
        Self(i64::from(priority.clamp(0, 255)) << 48 | create_time_millis)
    }

    fn of(task: &impl FlowControlled) -> Self {
        let (priority, create_time) = task.priority_and_age();
        Self::new(priority, create_time)
    }

    /// Whether this goes before `other` by more than a minute, or has a better priority key.
    fn is_much_better_than(self, other: Self) -> bool {
        other.0.wrapping_sub(self.0) > Self::SIGNIFICANT_MILLIS
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub cleanup: Property<CleanupOptions, Global>,
    /// How long to keep a concurrency limiter without tokens after its last use.
    pub concurrency_retention: Property<temporal_common::go::Duration, Global>,
    pub cancel_reservation_timeout: Property<temporal_common::go::Duration, Global>,
    /// Read once, at start.
    pub client_batcher: Property<BatcherOptions, Global>,
}

impl Config {
    pub fn new(collection: &Arc<Collection>) -> Self {
        use keys::matching_flow_control as fc;
        Self {
            cleanup: fc::READINESS_CLEANUP_OPTIONS.get(collection),
            concurrency_retention: fc::READINESS_CONCURRENCY_BLOCKED_RETENTION.get(collection),
            cancel_reservation_timeout: fc::READINESS_CANCEL_RESERVATION_TIMEOUT.get(collection),
            client_batcher: keys::flow_control::MATCHING_CLIENT_BATCHER_OPTIONS.get(collection),
        }
    }
}
