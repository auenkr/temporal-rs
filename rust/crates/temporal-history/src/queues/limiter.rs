//! Active ReleaseLimiter transfers. The workflow may already have been deleted.
use std::time::Duration;

use futures_util::future::join_all;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_proto::temporal::server::api::enums::v1::LimiterType;
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::ConcurrencyServiceBatchRequest;
use tokio::time::{Instant, timeout_at};

use super::TaskError;

/// Go's processReleaseLimiterTask sends one request per slot, even for repeated
/// keys. All requests share the transfer deadline and finish before the task returns.
pub async fn release_limiters<F>(
    namespace_id: &str,
    limiters: &[LimiterRef],
    batch: impl Fn(ConcurrencyServiceBatchRequest) -> F,
) -> Result<(), TaskError>
where
    F: Future<Output = Result<(), ServiceError>>,
{
    let deadline = Instant::now() + Duration::from_secs(3);
    let attempts = limiters.iter().map(|limiter| async {
        if limiter.limiter_type != LimiterType::Concurrency as i32 {
            let name = LimiterType::try_from(limiter.limiter_type)
                .map(|kind| format!("{kind:?}"))
                .unwrap_or_else(|_| limiter.limiter_type.to_string());
            return Err(TaskError::Terminal(format!(
                "unexpected limiter type {name}"
            )));
        }
        let request = ConcurrencyServiceBatchRequest {
            namespace_id: namespace_id.to_owned(),
            key: limiter.key.clone(),
            release_slots: vec![limiter.slot_id.clone()],
            ..Default::default()
        };
        timeout_at(deadline, batch(request))
            .await
            .map_err(|_| ServiceError::deadline_exceeded("context deadline exceeded"))?
            .map_err(TaskError::from)
    });
    let errors: Vec<_> = join_all(attempts)
        .await
        .into_iter()
        .filter_map(Result::err)
        .collect();
    let Some(first) = errors.first() else {
        return Ok(());
    };
    // Rust History cannot yet host the CHASM concurrency service. Preserve
    // the task for redrive even when ordinary terminal errors are dropped.
    if errors.iter().any(|error| {
        matches!(
            error.service().map(ServiceError::kind),
            Some(ErrorKind::Unimplemented)
        )
    }) {
        return Err(crate::error::Error::NotPorted("ConcurrencyService.Batch").into());
    }
    if errors.len() == 1 {
        return Err(first.clone());
    }
    let message = errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    if errors.iter().any(TaskError::is_terminal) {
        return Err(TaskError::Terminal(message));
    }
    // Keep the service code for the queue's retry policy and all messages in input order.
    let service = first.service().expect("batch errors are service errors");
    Err(ServiceError::new(service.kind().clone(), message).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Barrier;

    #[tokio::test(start_paused = true)]
    async fn concurrent_calls_share_one_deadline() {
        let barrier = Arc::new(Barrier::new(2));
        let entered = AtomicUsize::new(0);
        let limiter = LimiterRef {
            limiter_type: LimiterType::Concurrency as i32,
            ..Default::default()
        };
        let start = Instant::now();
        let error = release_limiters("ns", &[limiter.clone(), limiter], |_| {
            let barrier = barrier.clone();
            let entered = &entered;
            async move {
                barrier.wait().await;
                entered.fetch_add(1, Ordering::Relaxed);
                std::future::pending().await
            }
        })
        .await
        .unwrap_err();
        assert_eq!(entered.load(Ordering::Relaxed), 2);
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        assert_eq!(
            error.service().unwrap().message(),
            "context deadline exceeded\ncontext deadline exceeded"
        );
    }

    #[tokio::test]
    async fn missing_concurrency_service_preserves_the_transfer() {
        let limiter = LimiterRef {
            limiter_type: LimiterType::Concurrency as i32,
            ..Default::default()
        };
        let error = release_limiters("ns", &[limiter], |_| async {
            Err(ServiceError::unimplemented("unknown service"))
        })
        .await
        .unwrap_err();
        assert!(error.is_not_ported());
    }
}
