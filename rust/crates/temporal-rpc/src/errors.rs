//! The end of every request of the history and matching services (`ServiceErrorInterceptor`).

use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use temporal_common::error::ServiceError;
use temporal_common::log::tags;
use temporal_common::metrics::{Handler, defs::SERVICE_PANIC};
use tonic::Status;

const TRUNCATED: &str = "... <truncated>";

/// Turns a panic of a handler into an error, which is logged and counted (`CapturePanic`).
pub async fn catch_panic<T>(
    metrics: &Handler,
    handler: impl Future<Output = Result<T, ServiceError>>,
) -> Result<T, ServiceError> {
    let panic = match AssertUnwindSafe(handler).catch_unwind().await {
        Ok(result) => return result,
        Err(panic) => panic,
    };
    let text = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown");
    // The panic hook has the stack trace.
    let error = ServiceError::internal(format!("panic: {text}"));
    tracing::error!({ tags::ERROR } = %error, "Panic is captured");
    SERVICE_PANIC.with(metrics).record(1);
    Err(error)
}

/// Shortens messages that are longer than `limit` bytes. Details are kept.
pub fn truncate(error: ServiceError, limit: usize) -> ServiceError {
    let message = error.message();
    if message.len() <= limit {
        return error;
    }
    let end = message.floor_char_boundary(limit.saturating_sub(TRUNCATED.len()));
    error.with_message(format!("{}{TRUNCATED}", &message[..end]))
}

/// Runs a handler and prepares its error for the caller. `limit` is the setting
/// `system.maxServiceErrorMessageLength`.
pub async fn respond<T>(
    metrics: &Handler,
    limit: usize,
    handler: impl Future<Output = Result<T, ServiceError>>,
) -> Result<T, Status> {
    catch_panic(metrics, handler)
        .await
        .map_err(|error| truncate(error, limit).into())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use temporal_common::metrics::Capture;
    use tonic::Code;

    use super::*;

    #[tokio::test]
    async fn prepares_errors() {
        let capture = Arc::new(Capture::default());
        let metrics = capture.handler();
        let failed = async { Err::<(), _>(ServiceError::not_found("ä".repeat(20))) };
        let status = respond(&metrics, 20, failed).await.unwrap_err();
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), "ää... <truncated>");
        assert!(capture.named("service_panics").is_empty());

        let panicking = async { panic!("no {}", "way") };
        let status = respond::<()>(&metrics, 100, panicking).await.unwrap_err();
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), "panic: no way");
        assert_eq!(capture.named("service_panics").len(), 1);
    }
}
