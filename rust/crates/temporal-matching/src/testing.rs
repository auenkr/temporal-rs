//! What several tests need.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use temporal_common::clock::{Callback, RealTimeSource, Sleep, TimeSource, Timer};
use temporal_common::go::Duration;
use tokio::time::Instant;

/// Wall-clock time that passes as fast as the paused time of tokio.
#[derive(Debug)]
pub(crate) struct TokioTime {
    base: DateTime<Utc>,
    start: Instant,
}

impl TokioTime {
    pub fn started_now() -> Arc<dyn TimeSource> {
        Arc::new(Self {
            base: RealTimeSource.now(),
            start: Instant::now(),
        })
    }
}

impl TimeSource for TokioTime {
    fn now(&self) -> DateTime<Utc> {
        self.base + self.start.elapsed()
    }

    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer> {
        RealTimeSource.after_func(d, f)
    }

    fn sleep(&self, d: Duration) -> Sleep {
        RealTimeSource.sleep(d)
    }
}
