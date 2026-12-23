//! What happens around every operation: retries, metrics, health signals and rate limits
//! (`persistence_retryable_clients.go`, `persistence_metric_clients.go` and
//! `persistence_rate_limited_clients.go`).

use std::borrow::Cow;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{PersistenceError, Result};
use crate::tasks::{
    CATEGORY_ID_ARCHIVAL, CATEGORY_ID_OUTBOUND, CATEGORY_ID_REPLICATION, CATEGORY_ID_TIMER,
    CATEGORY_ID_TRANSFER, CATEGORY_ID_VISIBILITY, Category,
};

/// One operation of a manager.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Call {
    /// The Go method name.
    pub operation: &'static str,
    /// `None` is Go's `CallerSegmentMissing`.
    pub shard_id: Option<i32>,
    /// Set for operations on history tasks. Go appends its name to the rate limited API.
    pub task_category: Option<Category>,
}

impl Call {
    pub const fn new(operation: &'static str) -> Self {
        Self {
            operation,
            shard_id: None,
            task_category: None,
        }
    }

    pub const fn shard(mut self, shard_id: i32) -> Self {
        self.shard_id = Some(shard_id);
        self
    }

    pub const fn category(mut self, category: Category) -> Self {
        self.task_category = Some(category);
        self
    }

    /// The value of Go's `operation` metric tag.
    pub fn metric_operation(&self) -> Cow<'static, str> {
        match self.operation {
            "ReadMessages" => return "ReadQueueMessages".into(),
            "GetAckLevels" => return "GetAckLevel".into(),
            "GetDLQAckLevels" => return "GetDLQAckLevel".into(),
            "AddHistoryTasks" => return "AddTasks".into(),
            "InitializeSystemNamespaces" => return "InitializeSystemNamespace".into(),
            _ => {}
        }
        let Some(category) = self.task_category else {
            return self.operation.into();
        };
        let name = match category.id {
            CATEGORY_ID_TRANSFER => "Transfer",
            CATEGORY_ID_TIMER => "Timer",
            CATEGORY_ID_VISIBILITY => "Visibility",
            CATEGORY_ID_REPLICATION => "Replication",
            CATEGORY_ID_ARCHIVAL => "Archival",
            CATEGORY_ID_OUTBOUND => "Outbound",
            _ => return self.operation.into(),
        };
        match self.operation {
            "GetHistoryTasks" => format!("Get{name}Tasks").into(),
            "CompleteHistoryTask" if category == Category::OUTBOUND => {
                "CompleteOutboundTasks".into()
            }
            "CompleteHistoryTask" => format!("Complete{name}Task").into(),
            "RangeCompleteHistoryTasks" => format!("RangeComplete{name}Tasks").into(),
            other => other.into(),
        }
    }
}

/// Rate limits and observes attempts. The caller's name and type are not part of a call; an
/// implementation takes them from the context of the request, like Go's `headers.GetCallerInfo`.
pub trait Interceptor: Send + Sync {
    /// Refuses an attempt with `ResourceExhausted` if a rate limit is exceeded.
    fn admit(&self, _call: &Call) -> Result<()> {
        Ok(())
    }

    /// Reports an attempt, including a refused one.
    fn observe(&self, _call: &Call, _latency: Duration, _error: Option<&PersistenceError>) {}
}

#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    pub initial_interval: Duration,
    /// Factor between intervals.
    pub backoff: u32,
    pub max_attempts: u32,
    /// Also retry `ConditionFailed`, for operations that read again on each attempt.
    pub on_condition_failed: bool,
}

impl Default for RetryPolicy {
    /// Go's `CreatePersistenceClientRetryPolicy`.
    fn default() -> Self {
        Self {
            initial_interval: Duration::from_millis(50),
            backoff: 2,
            max_attempts: 2,
            on_condition_failed: false,
        }
    }
}

impl RetryPolicy {
    pub const NEVER: Self = Self {
        initial_interval: Duration::ZERO,
        backoff: 1,
        max_attempts: 1,
        on_condition_failed: false,
    };

    /// Go's `namespaceQueueRetryPolicy`.
    pub const NAMESPACE_QUEUE: Self = Self {
        initial_interval: Duration::from_millis(50),
        backoff: 1,
        max_attempts: 10,
        on_condition_failed: true,
    };

    fn retries(&self, error: &PersistenceError) -> bool {
        is_transient(error)
            || self.on_condition_failed && matches!(error, PersistenceError::ConditionFailed(_))
    }
}

#[derive(Clone, Default)]
pub struct Calls {
    retry: RetryPolicy,
    interceptor: Option<Arc<dyn Interceptor>>,
}

impl Calls {
    pub fn new(retry: RetryPolicy, interceptor: Option<Arc<dyn Interceptor>>) -> Self {
        Self { retry, interceptor }
    }

    /// The same with another retry policy.
    pub fn with_retry(&self, retry: RetryPolicy) -> Self {
        Self {
            retry,
            interceptor: self.interceptor.clone(),
        }
    }

    /// Runs an operation. `attempt` is called again after a transient error, so it must not have
    /// effects of its own outside the store.
    pub async fn run<T, F, Fut>(&self, call: Call, attempt: F) -> Result<T>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T>> + Send,
    {
        let mut delay = self.retry.initial_interval;
        for _ in 1..self.retry.max_attempts {
            match self.run_once(&call, &attempt).await {
                Err(e) if self.retry.retries(&e) => tokio::time::sleep(delay).await,
                result => return result,
            }
            delay *= self.retry.backoff;
        }
        self.run_once(&call, &attempt).await
    }

    async fn run_once<T, F, Fut>(&self, call: &Call, attempt: &F) -> Result<T>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T>> + Send,
    {
        let Some(interceptor) = &self.interceptor else {
            return attempt().await;
        };
        let start = Instant::now();
        let result = match interceptor.admit(call) {
            Ok(()) => attempt().await,
            Err(e) => Err(e),
        };
        interceptor.observe(call, start.elapsed(), result.as_ref().err());
        result
    }
}

/// Go's `client.IsPersistenceTransientError`. Data loss is retried because a read immediately after
/// a write can miss data on some databases.
fn is_transient(error: &PersistenceError) -> bool {
    matches!(
        error,
        PersistenceError::Unavailable(_) | PersistenceError::DataLoss(_)
    )
}
