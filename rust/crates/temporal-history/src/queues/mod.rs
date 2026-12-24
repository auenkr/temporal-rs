//! Queue processing (`go/service/history/queues`): loading the tasks of a shard, tracking which are
//! done, and splitting the work when some of it is slow.
//!
//! A [`Slice`] tracks the tasks of a [`Scope`]: a range of keys and a predicate. What a queue has not
//! finished is the list of scopes of its readers, which the shard record stores in the format of
//! [`convert`].

pub mod convert;
mod error;
mod executable;
mod grouper;
mod iterator;
mod monitor;
mod rescheduler;
mod routing;
mod scheduler;
mod scope;
mod slice;
#[cfg(test)]
pub(crate) mod testing;
mod throttle;

use std::sync::Arc;

pub use error::TaskError;
pub use executable::{Executable, ExecutableFactory};
pub use grouper::{GroupKey, Grouper};
pub use iterator::{Iterator, Page, TaskSource};
pub use monitor::{Alert, AlertType, Monitor, MonitorOptions, WATERMARK_PRECISION};
pub use rescheduler::Rescheduler;
pub use routing::{
    ActiveCluster, ActiveStandbyExecutor, Executor, NamespaceStateGate, StateLookup, task_priority,
};
pub use scheduler::{ChannelKey, QueueScheduler};
pub use scope::{Range, Scope};
pub use slice::{Slice, SliceContext, SliceId};
pub use throttle::{Admission, ThrottleKey, ThrottleState, is_controller_input};

/// A dynamic configuration value, read each time it is needed.
pub type Property<T> = Arc<dyn Fn() -> T + Send + Sync>;

/// The reader that starts with all tasks. Slow tasks move to readers with higher IDs.
pub const DEFAULT_READER_ID: i64 = 0;
