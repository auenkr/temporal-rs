//! Tasks behind the circuit breaker of their destination (`CircuitBreakerExecutable`).

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::circuit_breaker::CircuitBreaker;
use temporal_common::error::ServiceError;
use temporal_common::metrics::{Handler, defs};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use super::TaskError;
use crate::scheduler::Task;
use crate::time::Duration;

/// Does not execute the task while the breaker is open. Only [`TaskError::DestinationDown`] counts
/// as a failure of the destination.
pub struct BreakerTask<T: ?Sized> {
    pub task: Arc<T>,
    pub breaker: Arc<CircuitBreaker>,
    pub metrics: Handler,
}

#[async_trait]
impl<T: Task<Error = TaskError> + ?Sized> Task for BreakerTask<T> {
    type Error = TaskError;

    async fn execute(&self) -> Result<(), TaskError> {
        let permit = self.breaker.allow().map_err(|rejection| {
            defs::CIRCUIT_BREAKER_EXECUTABLE_BLOCKED
                .with(&self.metrics)
                .record(1);
            // Makes the next attempt wait longer, and keeps the task out of the dead letter queue.
            ServiceError::resource_exhausted(
                ResourceExhaustedCause::CircuitBreakerOpen,
                ResourceExhaustedScope::Namespace,
                format!("circuit breaker rejection: {rejection}"),
            )
        })?;
        match self.task.execute().await {
            Err(TaskError::DestinationDown { source, .. }) => {
                permit.done(false);
                source.map_or(Ok(()), |source| Err(*source))
            }
            result => {
                permit.done(true);
                result
            }
        }
    }

    fn handle_error(&self, err: TaskError) -> Result<(), TaskError> {
        self.task.handle_error(err)
    }

    fn retry_delay(&self, elapsed: Duration, attempt: i32, err: &TaskError) -> Option<Duration> {
        self.task.retry_delay(elapsed, attempt, err)
    }

    fn abort(&self) {
        self.task.abort();
    }

    fn ack(&self) {
        self.task.ack();
    }

    fn nack(&self, err: TaskError) {
        self.task.nack(err);
    }

    fn reschedule(&self) {
        self.task.reschedule();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use temporal_common::circuit_breaker::{Settings, State};
    use temporal_common::clock::EventTimeSource;
    use temporal_common::metrics::Capture;

    use super::*;

    struct Failing {
        error: TaskError,
        executions: AtomicU32,
    }

    #[async_trait]
    impl Task for Failing {
        type Error = TaskError;

        async fn execute(&self) -> Result<(), TaskError> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            Err(self.error.clone())
        }

        fn handle_error(&self, err: TaskError) -> Result<(), TaskError> {
            Err(err)
        }

        fn abort(&self) {}

        fn ack(&self) {}

        fn nack(&self, _: TaskError) {}

        fn reschedule(&self) {}
    }

    fn fixture(error: TaskError) -> (BreakerTask<Failing>, Arc<Capture>) {
        let time = Arc::new(EventTimeSource::new());
        let capture = Arc::new(Capture::default());
        let task = BreakerTask {
            task: Arc::new(Failing {
                error,
                executions: AtomicU32::new(0),
            }),
            breaker: Arc::new(CircuitBreaker::new(Settings::default(), time, |_, _| {})),
            metrics: capture.handler(),
        };
        (task, capture)
    }

    #[tokio::test]
    async fn blocks_tasks_of_a_destination_that_is_down() {
        let cause = || TaskError::from(ServiceError::unavailable("no answer"));
        let (task, capture) = fixture(TaskError::destination_down("down", Some(cause())));
        for _ in 0..6 {
            // The rest of the queue does not know about destinations.
            assert_eq!(task.execute().await, Err(cause()));
        }
        assert_eq!(task.breaker.state(), State::Open);

        let error = task.execute().await.unwrap_err();
        assert_eq!(task.task.executions.load(Ordering::SeqCst), 6);
        assert_eq!(
            error.to_string(),
            "circuit breaker rejection: circuit breaker is open"
        );
        let detail = error.resource_exhausted().unwrap();
        assert_eq!(detail.cause(), ResourceExhaustedCause::CircuitBreakerOpen);
        assert_eq!(detail.scope(), ResourceExhaustedScope::Namespace);
        assert_eq!(capture.named("circuit_breaker_executable_blocked").len(), 1);
    }

    #[tokio::test]
    async fn a_task_may_end_although_its_destination_is_down() {
        let (task, _) = fixture(TaskError::destination_down("down", None));
        for _ in 0..6 {
            assert_eq!(task.execute().await, Ok(()));
        }
        assert_eq!(task.breaker.state(), State::Open);
    }

    #[tokio::test]
    async fn other_errors_do_not_count() {
        let error = TaskError::from(ServiceError::unavailable("own database"));
        let (task, _) = fixture(error.clone());
        for _ in 0..10 {
            assert_eq!(task.execute().await, Err(error.clone()));
        }
        assert_eq!(task.breaker.state(), State::Closed);
    }
}
