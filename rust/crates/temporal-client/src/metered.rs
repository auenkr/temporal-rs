use std::fmt::{self, Write as _};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::headers::{self, CALLER_NAME, scope::current_caller};
use temporal_common::log::tags as log_tags;
use temporal_common::metrics::{Handler, defs, tags};
use temporal_common::tqid::{Partition, TaskQueueFamily};
use temporal_common::{go, metrics};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use tokio::time::Instant;
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::streams::{ReplicationCall, ReplicationStreams};
use crate::{Close, Routing};

/// The service that a client calls, for metrics and logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    History,
    Matching,
    Frontend,
    Admin,
    Operator,
}

impl Role {
    fn tag(self) -> &'static str {
        match self {
            Self::History => "history",
            Self::Matching => "matching",
            Self::Frontend => "frontend",
            Self::Admin => "admin",
            Self::Operator => "operator",
        }
    }

    /// The operation of replication streams.
    fn stream(self) -> &'static str {
        match self {
            Self::Admin => "AdminClientStreamWorkflowReplicationMessages",
            _ => "HistoryClientStreamWorkflowReplicationMessages",
        }
    }

    /// Whether errors are too common or uninteresting for the log.
    fn is_quiet(self, error: &ServiceError) -> bool {
        match error.kind() {
            ErrorKind::Cancelled
            | ErrorKind::DeadlineExceeded
            | ErrorKind::NotFound(_)
            | ErrorKind::QueryFailed(_)
            | ErrorKind::NamespaceNotFound(_)
            | ErrorKind::WorkflowExecutionAlreadyStarted(_)
            | ErrorKind::ResourceExhausted(_) => true,
            ErrorKind::StickyWorkerUnavailable | ErrorKind::NewerBuildExists(_) => {
                self == Self::Matching
            }
            ErrorKind::WorkflowNotReady => self != Self::Matching,
            _ => false,
        }
    }
}

/// Reports the requests of another client in metrics.
pub struct Metered<S: ?Sized> {
    metrics: metrics::Handler,
    role: Role,
    pub(crate) inner: Arc<S>,
}

impl<S: ?Sized> Metered<S> {
    pub fn new(inner: Arc<S>, role: Role, metrics: metrics::Handler) -> Self {
        Self {
            metrics,
            role,
            inner,
        }
    }

    pub(crate) fn start(&self, operation: &str, metadata: &MetadataMap) -> Recording {
        let mut caller = headers::get(metadata, CALLER_NAME);
        if caller.is_empty() {
            caller = current_caller().name;
        }
        let metrics = self.metrics.with_tags(&[
            tags::operation(operation),
            tags::namespace(&caller),
            tags::service_role(self.role.tag()),
        ]);
        defs::CLIENT_REQUESTS.with(&metrics).record(1);
        Recording {
            metrics,
            role: self.role,
            start: Instant::now(),
            finished: false,
        }
    }
}

/// A request in progress. Dropping it means that the caller has given up.
pub(crate) struct Recording {
    metrics: Handler,
    role: Role,
    start: Instant,
    finished: bool,
}

impl Recording {
    /// Counts tasks and polls that another partition has forwarded.
    pub fn forwarded(&self, source: &str, queue: Option<&TaskQueue>) {
        let Some(queue) = queue else {
            return;
        };
        if !source.is_empty() {
            defs::MATCHING_CLIENT_FORWARDED_COUNTER
                .with(&self.metrics)
                .record(1);
        } else if let Err(error) = TaskQueueFamily::new("", &queue.name) {
            tracing::info!(
                { log_tags::ERROR } = %error,
                proto = queue.name,
                "invalid tq name"
            );
            defs::MATCHING_CLIENT_INVALID_TASK_QUEUE_NAME
                .with(&self.metrics)
                .record(1);
        }
    }

    pub fn finish<T>(mut self, result: Result<T, Status>) -> Result<T, Status> {
        self.finished = true;
        if let Err(status) = &result {
            self.failed(&status.clone().into());
        }
        result
    }

    fn failed(&self, error: &ServiceError) {
        let kind = type_name(error);
        if !self.role.is_quiet(error) {
            tracing::info!(
                { log_tags::ERROR } = %error,
                { log_tags::SERVICE_ERROR_TYPE } = kind,
                "{} client encountered error",
                self.role.tag()
            );
        }
        defs::CLIENT_FAILURES
            .with(&self.metrics)
            .record_with(1, &[tags::service_error_type(&kind)]);
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        if !self.finished {
            self.failed(&ServiceError::cancelled("context canceled"));
        }
        let elapsed = i64::try_from(self.start.elapsed().as_nanos()).unwrap_or(i64::MAX);
        defs::CLIENT_LATENCY
            .with(&self.metrics)
            .record(go::Duration::from_nanos(elapsed));
    }
}

/// The name of the error's type in Go.
fn type_name(error: &ServiceError) -> String {
    /// Takes the leading identifier, which is the name of the variant in derived `Debug` output.
    struct Variant(String);

    impl fmt::Write for Variant {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            for c in s.chars() {
                if !c.is_ascii_alphanumeric() {
                    return Err(fmt::Error);
                }
                self.0.push(c);
            }
            Ok(())
        }
    }

    match error.kind() {
        ErrorKind::Unknown => "errors.errorString".into(),
        ErrorKind::Grpc(_) => "status.Error".into(),
        ErrorKind::Cancelled => "serviceerror.Canceled".into(),
        kind => {
            let mut name = Variant("serviceerror.".into());
            // The error only means that the name is complete.
            let _ = write!(name, "{kind:?}");
            name.0
        }
    }
}

#[tonic::async_trait]
impl<S, Req, Res> ReplicationStreams<Req, Res> for Metered<S>
where
    S: ReplicationStreams<Req, Res> + ?Sized,
    Req: Send + 'static,
    Res: Send + 'static,
{
    async fn open(&self, metadata: MetadataMap) -> Result<ReplicationCall<Req, Res>, Status> {
        let recording = self.start(self.role.stream(), &metadata);
        recording.finish(self.inner.open(metadata).await)
    }
}

impl<S: Routing + ?Sized> Routing for Metered<S> {
    fn route(&self, partition: &Partition) -> Result<String, ServiceError> {
        self.inner.route(partition)
    }

    fn next_route_change(&self, partition: &Partition) -> Option<DateTime<Utc>> {
        self.inner.next_route_change(partition)
    }
}

impl<S: Close + ?Sized> Close for Metered<S> {
    fn close(&self) {
        self.inner.close();
    }
}
