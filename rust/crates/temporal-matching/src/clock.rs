//! Wall-clock time as unix nanoseconds, replaceable in tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const NANOS_PER_SECOND: i64 = 1_000_000_000;
pub const NANOS_PER_MILLI: i64 = 1_000_000;

pub trait TimeSource: Send + Sync {
    fn unix_nanos(&self) -> i64;
}

/// The system clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemTimeSource;

impl TimeSource for SystemTimeSource {
    fn unix_nanos(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => duration_nanos(d),
            Err(e) => -duration_nanos(e.duration()),
        }
    }
}

/// A clock that only moves when told to.
#[derive(Debug, Default, Clone)]
pub struct ManualTimeSource(Arc<AtomicI64>);

impl ManualTimeSource {
    pub fn new(unix_nanos: i64) -> Self {
        Self(Arc::new(AtomicI64::new(unix_nanos)))
    }

    pub fn set(&self, unix_nanos: i64) {
        self.0.store(unix_nanos, Ordering::SeqCst);
    }

    pub fn advance(&self, by: Duration) {
        self.0.fetch_add(duration_nanos(by), Ordering::SeqCst);
    }
}

impl TimeSource for ManualTimeSource {
    fn unix_nanos(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// The nanoseconds in `d`, limited to what fits, as in Go's `time.Duration`.
pub fn duration_nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}
