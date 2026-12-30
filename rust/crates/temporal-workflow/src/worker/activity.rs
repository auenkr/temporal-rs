//! Runs an activity that the server handed out.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use chrono::{DateTime, Utc};
use temporal_common::{error::ErrorKind, go, timestamp::from_proto_duration};
use temporal_proto::temporal::api::{
    common::v1::Payloads,
    failure::v1::Failure,
    workflowservice::v1::{
        PollActivityTaskQueueResponse, RecordActivityTaskHeartbeatRequest,
        RespondActivityTaskCanceledRequest, RespondActivityTaskCompletedRequest,
        RespondActivityTaskFailedRequest,
    },
};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{Shared, unregistered};
use crate::{ActivityContext, ActivityInfo, Error, local};

type Outcome = Result<Option<Payloads>, Error>;

tokio::task_local! {
    static CHECKPOINT: mpsc::Sender<oneshot::Sender<()>>;
}

impl ActivityContext {
    /// In a remote activity's main task, send a detail-free heartbeat and
    /// wait for cancellation feedback before issuing the next read.
    pub async fn heartbeat_and_wait(&self) {
        let Ok(sender) = CHECKPOINT.try_with(Clone::clone) else {
            self.heartbeat(None);
            return;
        };
        let (done, response) = oneshot::channel();
        if sender.send(done).await.is_ok() {
            let _ = response.await;
        }
    }
}

/// What the server says to a heartbeat.
struct Answer {
    cancel_requested: bool,
    /// It has the details, or the activity has to end. Only then the next heartbeat has to wait.
    is_final: bool,
}

/// Heartbeats are sent at most this often.
fn heartbeat_interval(timeout: go::Duration, maximum: Duration) -> Duration {
    let interval = if timeout > go::Duration::ZERO {
        timeout.to_std().mul_f64(0.8)
    } else {
        Duration::from_secs(30)
    };
    interval.min(if maximum.is_zero() {
        Duration::from_secs(60)
    } else {
        maximum
    })
}

fn time(timestamp: Option<&prost_types::Timestamp>) -> DateTime<Utc> {
    timestamp
        .and_then(|t| DateTime::from_timestamp(t.seconds, u32::try_from(t.nanos).ok()?))
        .unwrap_or_default()
}

/// The error of an activity that ended as cancelled though nobody cancelled it.
fn unexpected_cancel(error: Error) -> Failure {
    let message = format!("unexpected activity cancel error: {error}");
    let mut failure: Failure = Error::application(message, "wrapError", false).into();
    failure.cause = Some(Box::new(error.into()));
    failure
}

impl Shared {
    pub(super) async fn process_activity_task(&self, mut task: PollActivityTaskQueueResponse) {
        let cancel = self.end_activities.child_token();
        let (heartbeat, mut beats) = watch::channel(None);
        let heartbeat_timeout = from_proto_duration(task.heartbeat_timeout.as_ref());
        let interval = heartbeat_interval(
            heartbeat_timeout,
            self.config.max_heartbeat_throttle_interval,
        );
        let scheduled_time = time(task.scheduled_time.as_ref());
        let now = Utc::now();
        let mut left = from_proto_duration(task.start_to_close_timeout.as_ref()).to_std();
        let to_close = from_proto_duration(task.schedule_to_close_timeout.as_ref());
        if to_close > go::Duration::ZERO {
            let passed = (now - scheduled_time).to_std().unwrap_or_default();
            left = left.min(to_close.to_std().saturating_sub(passed));
        }
        let activity_type = task.activity_type.take().unwrap_or_default().name;
        let info = ActivityInfo {
            activity_id: task.activity_id.clone(),
            activity_type,
            attempt: task.attempt,
            namespace: task.workflow_namespace.clone(),
            task_queue: self.config.task_queue.clone(),
            workflow_type: task.workflow_type.take().unwrap_or_default().name,
            workflow_execution: task.workflow_execution.take().unwrap_or_default(),
            scheduled_time,
            started_time: time(task.started_time.as_ref()),
            deadline: chrono::Duration::from_std(left)
                .ok()
                .and_then(|left| now.checked_add_signed(left))
                .unwrap_or(DateTime::<Utc>::MAX_UTC),
            heartbeat_timeout,
            is_local: false,
            heartbeat_details: task.heartbeat_details.take(),
        };
        let resource = match info.workflow_execution.workflow_id.as_str() {
            "" => format!("activity:{}", info.activity_id),
            id => format!("workflow:{id}"),
        };
        let activity = match self.registry.find_activity(&info.activity_type) {
            Ok(activity) => activity,
            Err(message) => {
                return self
                    .respond(&task, &resource, Err(unregistered(message)), false)
                    .await;
            }
        };
        let deadline = Instant::now() + left;
        let name = info.activity_type.clone();
        let context = ActivityContext {
            info,
            cancel: cancel.clone(),
            heartbeat: Some(heartbeat),
        };
        let (checkpoint, mut checks) = mpsc::channel(1);
        let run = tokio::spawn(CHECKPOINT.scope(checkpoint, activity(context, task.input.take())));

        let requested = AtomicBool::new(false);
        // Held while a heartbeat is on its way that was not held back.
        let sending = Mutex::new(());
        let result = {
            let sends = async {
                let mut held_back = false;
                // Ends with the activity, which holds the sender.
                while beats.changed().await.is_ok() {
                    let guard = if held_back {
                        None
                    } else {
                        Some(sending.lock().await)
                    };
                    let details = beats.borrow_and_update().clone();
                    let answer = self
                        .beat(&task, &resource, details, interval, &cancel)
                        .await;
                    requested.fetch_or(answer.cancel_requested, Ordering::Relaxed);
                    drop(guard);
                    held_back = false;
                    if answer.is_final {
                        tokio::select! {
                            () = tokio::time::sleep(interval) => {}
                            () = self.stopping.cancelled() => {}
                        }
                        held_back = beats.has_changed().unwrap_or(false);
                    }
                }
                std::future::pending::<()>().await;
            };
            tokio::pin!(sends);
            let checkpoints = async {
                while let Some(done) = checks.recv().await {
                    let answer = self.beat(&task, &resource, None, interval, &cancel).await;
                    requested.fetch_or(answer.cancel_requested, Ordering::Relaxed);
                    let _ = done.send(());
                }
                std::future::pending::<()>().await;
            };
            let result = tokio::select! {
                biased;
                result = run => result.unwrap_or_else(|error| Err(local::panicked(error))),
                () = tokio::time::sleep_until(deadline) => {
                    // The server knows as well.
                    cancel.cancel();
                    tracing::info!(activity_type = name, "Activity ran into its timeout");
                    return;
                }
                () = &mut sends => return,
                () = checkpoints => return,
            };
            // In Go, `RecordHeartbeat` returns after the server's answer unless it holds the
            // details back. Those are sent with the context of the activity, which ends here.
            tokio::select! {
                biased;
                _ = sending.lock() => {}
                () = cancel.cancelled() => {}
                () = &mut sends => {}
            }
            result
        };
        // The next attempt can go on from what was held back. A server that ended the activity does
        // not need it. The receiver itself reports no change after the activity dropped the sender.
        let ended_by_server = cancel.is_cancelled() && !self.end_activities.is_cancelled();
        let unsent = {
            let latest = beats.borrow_and_update();
            latest.has_changed().then(|| latest.clone())
        };
        if let Some(details) = unsent
            && result.is_err()
            && !ended_by_server
        {
            self.beat(&task, &resource, details, interval, &cancel)
                .await;
        }
        self.respond(&task, &resource, result, requested.into_inner())
            .await;
    }

    /// Sends a heartbeat and cancels the activity if the server does not want it to go on.
    async fn beat(
        &self,
        task: &PollActivityTaskQueueResponse,
        resource: &str,
        details: Option<Payloads>,
        interval: Duration,
        cancel: &CancellationToken,
    ) -> Answer {
        let request = RecordActivityTaskHeartbeatRequest {
            task_token: task.task_token.clone(),
            details,
            identity: self.config.identity.clone(),
            namespace: self.config.namespace.clone(),
            resource_id: resource.to_owned(),
        };
        let timeout = interval.clamp(Duration::from_secs(1), Duration::from_secs(10));
        let result = self
            .client
            .call_within(timeout, request, |mut c, r| async move {
                c.record_activity_task_heartbeat(r).await
            })
            .await;
        match result {
            Ok(response) => {
                if response.cancel_requested || response.activity_paused || response.activity_reset
                {
                    cancel.cancel();
                }
                Answer {
                    cancel_requested: response.cancel_requested,
                    is_final: true,
                }
            }
            Err(error) => {
                tracing::warn!(%error, "RecordActivityHeartbeat with error");
                // An activity goes on after a server that was unavailable for as long as the call
                // may take. It has timed out only if the server says so.
                let gone = matches!(
                    error.kind(),
                    ErrorKind::NotFound(_)
                        | ErrorKind::NamespaceNotActive(_)
                        | ErrorKind::NamespaceNotFound(_)
                );
                if gone {
                    cancel.cancel();
                }
                Answer {
                    cancel_requested: false,
                    is_final: gone,
                }
            }
        }
    }

    #[allow(deprecated)]
    async fn respond(
        &self,
        task: &PollActivityTaskQueueResponse,
        resource: &str,
        outcome: Outcome,
        cancel_requested: bool,
    ) {
        let task_token = task.task_token.clone();
        let identity = self.config.identity.clone();
        let namespace = self.config.namespace.clone();
        let resource_id = resource.to_owned();
        let worker_version = self.options.version_stamp();
        let (deployment, deployment_options) = self.options.deployment();
        let result = match outcome {
            Ok(result) => {
                let request = RespondActivityTaskCompletedRequest {
                    task_token,
                    result,
                    identity,
                    namespace,
                    resource_id,
                    worker_version,
                    deployment,
                    deployment_options,
                };
                self.client
                    .call(request, |mut c, r| async move {
                        c.respond_activity_task_completed(r).await
                    })
                    .await
                    .map(drop)
            }
            Err(error) if cancel_requested && error.is_canceled() => {
                let request = RespondActivityTaskCanceledRequest {
                    task_token,
                    details: error.canceled_info().and_then(|info| info.details.clone()),
                    identity,
                    namespace,
                    resource_id,
                    worker_version,
                    deployment,
                    deployment_options,
                };
                self.client
                    .call(request, |mut c, r| async move {
                        c.respond_activity_task_canceled(r).await
                    })
                    .await
                    .map(drop)
            }
            Err(error) => {
                let failure = if error.is_canceled() {
                    unexpected_cancel(error)
                } else {
                    error.into()
                };
                let request = RespondActivityTaskFailedRequest {
                    task_token,
                    failure: Some(failure),
                    identity,
                    namespace,
                    resource_id,
                    worker_version,
                    deployment,
                    deployment_options,
                    ..Default::default()
                };
                self.client
                    .call(request, |mut c, r| async move {
                        c.respond_activity_task_failed(r).await
                    })
                    .await
                    .map(drop)
            }
        };
        if let Err(error) = result {
            tracing::warn!(%error, activity_id = task.activity_id, "Failed to report an activity");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeats_leave_time_before_the_timeout() {
        assert_eq!(
            heartbeat_interval(go::Duration::from_secs(300), Duration::from_secs(1)),
            Duration::from_secs(1)
        );
        assert_eq!(
            heartbeat_interval(go::Duration::from_secs(10), Duration::ZERO),
            Duration::from_secs(8)
        );
        assert_eq!(
            heartbeat_interval(go::Duration::from_secs(600), Duration::ZERO),
            Duration::from_secs(60)
        );
        assert_eq!(
            heartbeat_interval(go::Duration::ZERO, Duration::ZERO),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn a_cancellation_that_nobody_asked_for_is_a_failure() {
        let failure = unexpected_cancel(Error::canceled(None));
        assert_eq!(
            failure.message,
            "unexpected activity cancel error: canceled"
        );
        assert!(failure.cause.is_some());
    }
}
