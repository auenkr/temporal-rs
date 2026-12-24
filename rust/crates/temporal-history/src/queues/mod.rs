//! Queue processing (`go/service/history/queues`): loading the tasks of a shard, tracking which are
//! done, and splitting the work when some of it is slow.
//!
//! A [`Slice`] tracks the tasks of a [`Scope`]: a range of keys and a predicate. What a queue has not
//! finished is the list of scopes of its readers, which the shard record stores in the format of
//! [`convert`].

mod assigner;
mod breaker;
pub mod convert;
mod dlq_rules;
mod dlq_writer;
mod error;
mod executable;
mod executor;
mod grouper;
mod iterator;
mod limiter;
mod monitor;
mod queue;
mod queued_task;
mod reader;
mod rescheduler;
mod routing;
mod scheduler;
mod scope;
mod service;
mod slice;
mod task_type;
#[cfg(test)]
pub(crate) mod testing;
mod throttle;

use std::sync::Arc;

pub use assigner::PriorityAssigner;
pub use breaker::BreakerTask;
pub use dlq_rules::DlqErrorRules;
pub use dlq_writer::DlqWriter;
pub use error::TaskError;
pub use executable::{Executable, ExecutableFactory};
pub use executor::{ActiveStandbyExecutor, ExecuteResponse, Executor};
pub use grouper::{GroupKey, Grouper, outbound_group};
pub use iterator::{Iterator, Page, TaskSource};
pub use limiter::release_limiters;
pub use monitor::{Alert, AlertType, Monitor, MonitorOptions, WATERMARK_PRECISION};
pub(crate) use queue::Queue;
pub use queued_task::{DlqOptions, QueueContext, QueuedTask};
pub use reader::{Reader, ShardTaskSource};
pub use rescheduler::Rescheduler;
pub use routing::{ActiveCluster, ClusterLookup, NamespaceStateGate, StateLookup, task_priority};
pub use scheduler::{ChannelKey, FairScheduler, LimitedScheduler, QueueScheduler, TaskLabels};
pub use scope::{Range, Scope};
pub use service::{QueueEngineFactory, QueueOptions};
pub use slice::{Slice, SliceContext, SliceId};
pub use task_type::{TaskNames, state_machine_timer_name, task_type_name};
pub use throttle::{Admission, ThrottleKey, ThrottleState, is_controller_input};

/// A dynamic configuration value, read each time it is needed.
pub type Property<T> = Arc<dyn Fn() -> T + Send + Sync>;

/// The reader that starts with all tasks. Slow tasks move to readers with higher IDs.
pub const DEFAULT_READER_ID: i64 = 0;
