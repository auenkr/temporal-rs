//! The [`Interceptor`] of the services: rate limits, metrics and health signals.

use std::sync::Arc;
use std::time::Duration;

use temporal_common::go;
use temporal_common::headers::current_caller;
use temporal_common::metrics::{Handler, defs, tags};
use temporal_dynamicconfig::{Global, Property};

use super::calls::{Call, Interceptor};
use super::health::HealthSignals;
use super::limits::PersistenceLimits;
use crate::error::{PersistenceError, Result};

/// Takes the caller from `temporal_common::headers::scope`, so requests must run in the scope of
/// their headers.
pub struct ClientInterceptor {
    pub limits: Option<PersistenceLimits>,
    pub metrics: Handler,
    pub signals: Option<Arc<HealthSignals>>,
    pub data_loss_metrics: Property<bool, Global>,
}

impl Interceptor for ClientInterceptor {
    fn admit(&self, call: &Call<'_>) -> Result<()> {
        match &self.limits {
            Some(limits) => limits.admit(call, current_caller()),
            None => Ok(()),
        }
    }

    fn observe(&self, call: &Call<'_>, latency: Duration, error: Option<&PersistenceError>) {
        if let Some(signals) = &self.signals {
            signals.record(call.shard_id, latency, error);
        }
        let operation = call.metric_operation();
        let caller = tags::namespace(&current_caller().name);
        let handler = self
            .metrics
            .with_tags(&[tags::operation(&operation), caller.clone()]);
        defs::PERSISTENCE_REQUESTS.with(&handler).record(1);
        let nanos = i64::try_from(latency.as_nanos()).unwrap_or(i64::MAX);
        defs::PERSISTENCE_LATENCY
            .with(&handler)
            .record(go::Duration::from_nanos(nanos));
        let Some(error) = error else {
            return;
        };
        defs::PERSISTENCE_ERROR_WITH_TYPE
            .with(&handler)
            .record_with(1, &[tags::service_error_type(error.go_type_name())]);
        use PersistenceError as E;
        match error {
            E::ShardAlreadyExist(_)
            | E::ShardOwnershipLost { .. }
            | E::AppendHistoryTimeout(_)
            | E::CurrentWorkflowConditionFailed(_)
            | E::WorkflowConditionFailed { .. }
            | E::WorkflowRunAlreadyExists { .. }
            | E::ConditionFailed(_)
            | E::Timeout(_)
            | E::InvalidArgument(_)
            | E::NamespaceAlreadyExists(_)
            | E::NotFound(_)
            | E::NamespaceNotFound(_) => {}
            e if e.is_cancelled() => {}
            E::ResourceExhausted { cause, scope, .. } => {
                defs::PERSISTENCE_ERR_RESOURCE_EXHAUSTED_COUNTER
                    .with(&handler)
                    .record_with(
                        1,
                        &[
                            tags::resource_exhausted_cause(*cause),
                            tags::resource_exhausted_scope(*scope),
                        ],
                    );
            }
            e => {
                tracing::error!(error = %e, operation = %operation, "Operation failed with internal error.");
                defs::PERSISTENCE_FAILURES.with(&handler).record(1);
            }
        }
        if matches!(error, E::DataLoss(_)) && self.data_loss_metrics.get() {
            let (workflow_id, run_id) = call.run.unwrap_or_default();
            defs::DATA_LOSS_COUNTER.with(&self.metrics).record_with(
                1,
                &[
                    caller,
                    tags::Tag::new("workflow_id", workflow_id),
                    tags::Tag::new("run_id", run_id),
                    tags::operation(&operation),
                    tags::Tag::new("error", error.to_string()),
                ],
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::headers::{CallerInfo, caller_type, scope};
    use temporal_common::metrics::Capture;

    use super::super::{Calls, RetryPolicy};
    use super::*;

    fn calls(metrics: &Arc<Capture>) -> Calls {
        let interceptor = ClientInterceptor {
            limits: None,
            metrics: metrics.handler(),
            signals: None,
            data_loss_metrics: Property::fixed(true),
        };
        Calls::new(RetryPolicy::NEVER, Some(Arc::new(interceptor)))
    }

    #[tokio::test]
    async fn records_the_caller_and_the_error() {
        let metrics = Arc::new(Capture::default());
        let caller = CallerInfo::new("ns", caller_type::API, "");
        let call = Call::new("AddHistoryTasks").shard(1).run("workflow", "run");
        let result: Result<()> = scope::with_caller(
            caller,
            calls(&metrics).run(call, || async {
                Err(PersistenceError::DataLoss("lost".into()))
            }),
        )
        .await;
        assert!(result.is_err());
        let requests = metrics.named("persistence_requests");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].tags["operation"], "AddTasks");
        assert_eq!(requests[0].tags["namespace"], "ns");
        let errors = metrics.named("persistence_error_with_type");
        assert_eq!(errors[0].tags["error_type"], "serviceerror.DataLoss");
        assert_eq!(metrics.named("persistence_errors").len(), 1);
        let lost = metrics.named(defs::DATA_LOSS_COUNTER.name());
        assert_eq!(lost[0].tags["workflow_id"], "workflow");
        assert_eq!(lost[0].tags["run_id"], "run");
    }

    #[tokio::test]
    async fn conflicts_are_not_failures() {
        let metrics = Arc::new(Capture::default());
        let result: Result<()> = calls(&metrics)
            .run(Call::new("UpdateShard"), || async {
                Err(PersistenceError::ConditionFailed("conflict".into()))
            })
            .await;
        assert!(result.is_err());
        let errors = metrics.named("persistence_error_with_type");
        assert_eq!(
            errors[0].tags["error_type"],
            "persistence.ConditionFailedError"
        );
        assert!(metrics.named("persistence_errors").is_empty());
    }

    /// A caller that gives up drops the future. A database that hangs must still show.
    #[tokio::test]
    async fn abandoned_calls_are_recorded() {
        let metrics = Arc::new(Capture::default());
        let calls = calls(&metrics);
        let hanging = calls.run(Call::new("UpdateShard"), || {
            std::future::pending::<Result<()>>()
        });
        let timeout = tokio::time::timeout(Duration::from_millis(5), hanging).await;
        assert!(timeout.is_err());
        let errors = metrics.named("persistence_error_with_type");
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].tags["error_type"], "context.Canceled");
        assert!(metrics.named("persistence_errors").is_empty());
    }
}
