//! Local activities: activities that run in the worker of the workflow, during a workflow task.

use std::{any::Any, sync::Arc, time::Instant};

use chrono::{DateTime, Utc};
use temporal_common::{
    go::math,
    quotas::{RateLimiter, SimpleRateLimiter},
    timestamp::{from_proto_duration, to_proto_duration},
};
use temporal_proto::temporal::api::{
    common::v1::{Payloads, RetryPolicy, WorkflowExecution},
    enums::v1::TimeoutType,
    sdk::v1::EventGroupMarker,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc::UnboundedSender, watch};
use tokio_util::sync::CancellationToken;

use crate::{
    Duration, Error, LocalActivityOptions,
    env::{Env, FutureId, Info},
    registry::{Activity, Registry},
};

#[derive(Clone, Debug)]
pub struct ActivityInfo {
    pub activity_id: String,
    pub activity_type: String,
    pub attempt: i32,
    pub namespace: String,
    pub task_queue: String,
    pub workflow_type: String,
    pub workflow_execution: WorkflowExecution,
    pub scheduled_time: DateTime<Utc>,
    pub started_time: DateTime<Utc>,
    pub deadline: DateTime<Utc>,
    /// Zero for a local activity, which has none.
    pub heartbeat_timeout: Duration,
    pub is_local: bool,
    /// What the attempt before reported last.
    pub heartbeat_details: Option<Payloads>,
}

/// What a running activity gets.
#[derive(Clone, Debug)]
pub struct ActivityContext {
    pub info: ActivityInfo,
    /// Cancelled when nobody waits for the result any more, also after the deadline.
    pub cancel: CancellationToken,
    /// Where [`Self::heartbeat`] puts the details. Nothing for a local activity.
    pub heartbeat: Option<watch::Sender<Option<Payloads>>>,
}

impl ActivityContext {
    /// Tells the server that the activity still runs. Does nothing for a local activity.
    pub fn heartbeat(&self, details: Option<Payloads>) {
        if let Some(heartbeat) = &self.heartbeat {
            heartbeat.send_replace(details);
        }
    }
}

/// A local activity that the workflow waits for.
pub(crate) struct LocalTask {
    pub id: String,
    pub activity_type: String,
    pub options: LocalActivityOptions,
    pub attempt: i32,
    pub future: FutureId,
    pub cancel: CancellationToken,
    /// What its marker is marked with.
    pub event_groups: Vec<EventGroupMarker>,
    input: Option<Payloads>,
    /// When it is started by the workflow task, for its first attempt.
    scheduled: DateTime<Utc>,
    /// No attempt may start after this.
    expires: Option<DateTime<Utc>>,
    started: bool,
    /// Attempts are counted for metering from the second workflow task on.
    attempts: u32,
    past_first_task: bool,
}

impl Drop for LocalTask {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// What the workflow task loop hears from local activities.
pub(crate) enum LocalEvent {
    Finished {
        id: String,
        result: Result<Option<Payloads>, Error>,
    },
    TryAgain {
        id: String,
    },
}

/// Fills in the defaults.
pub(crate) fn validate(mut options: LocalActivityOptions) -> Result<LocalActivityOptions, String> {
    let (to_close, to_start) = (options.schedule_to_close, options.start_to_close);
    if to_close < Duration::ZERO {
        return Err("negative ScheduleToCloseTimeout".to_owned());
    }
    if to_start < Duration::ZERO {
        return Err("negative StartToCloseTimeout".to_owned());
    }
    match (to_close.is_zero(), to_start.is_zero()) {
        (true, true) => {
            return Err(
                "at least one of ScheduleToCloseTimeout and StartToCloseTimeout is \
                        required"
                    .to_owned(),
            );
        }
        (true, false) => options.schedule_to_close = to_start,
        (false, true) => options.start_to_close = to_close,
        (false, false) => {}
    }
    let policy = options.retry_policy.get_or_insert_default();
    if policy.backoff_coefficient == 0.0 {
        policy.backoff_coefficient = 2.0;
    }
    if from_proto_duration(policy.initial_interval.as_ref()).is_zero() {
        policy.initial_interval = Some(to_proto_duration(Duration::SECOND));
    }
    if from_proto_duration(policy.maximum_interval.as_ref()).is_zero() {
        let initial = from_proto_duration(policy.initial_interval.as_ref());
        policy.maximum_interval = Some(to_proto_duration(initial * 100));
    }
    Ok(options)
}

fn plus(time: DateTime<Utc>, duration: Duration) -> DateTime<Utc> {
    let sum = time.checked_add_signed(chrono::Duration::nanoseconds(duration.0));
    sum.unwrap_or(DateTime::<Utc>::MAX_UTC)
}

impl LocalTask {
    pub fn new(
        id: String,
        activity_type: String,
        input: Option<Payloads>,
        options: LocalActivityOptions,
        scheduled: DateTime<Utc>,
        attempt: i32,
        future: FutureId,
    ) -> Self {
        let expires = (options.schedule_to_close > Duration::ZERO)
            .then(|| plus(scheduled, options.schedule_to_close));
        Self {
            id,
            activity_type,
            options,
            attempt,
            future,
            cancel: CancellationToken::new(),
            event_groups: Vec::new(),
            input,
            scheduled,
            expires,
            started: false,
            attempts: 0,
            past_first_task: false,
        }
    }

    /// The attempts that count for metering.
    pub fn metered_attempts(&self) -> u32 {
        if self.past_first_task {
            self.attempts
        } else {
            0
        }
    }

    pub fn next_workflow_task(&mut self) {
        self.attempts = 0;
        self.past_first_task = true;
    }

    /// How long to wait before the next attempt. Nothing if there is none.
    pub fn backoff(&self, error: &Error, now: DateTime<Utc>) -> Option<Duration> {
        let policy = self.options.retry_policy.as_ref()?;
        if error.is_canceled() {
            return None;
        }
        backoff(policy, self.attempt, error, now, self.expires)
    }

    /// Runs the current attempt in the background.
    fn attempt(
        &mut self,
        info: &Info,
        activity: Result<Activity, String>,
        limits: Option<&Arc<LocalLimits>>,
        events: &Events,
    ) {
        let (id, events) = (self.id.clone(), events.clone());
        if self.cancel.is_cancelled() {
            let _ = events.send(LocalEvent::Finished {
                id,
                result: Err(Error::canceled(None)),
            });
            return;
        }
        self.attempts += 1;
        let activity = match activity {
            Ok(activity) => activity,
            Err(message) => {
                let result = Err(Error::application(message, "", true));
                let _ = events.send(LocalEvent::Finished { id, result });
                return;
            }
        };
        let to_close = self.options.schedule_to_close;
        let to_start = self.options.start_to_close;
        let closes = plus(self.scheduled, to_close);
        let expires = self.expires.filter(|_| self.attempt > 1);
        let mut info = ActivityInfo {
            activity_id: id.clone(),
            activity_type: self.activity_type.clone(),
            attempt: self.attempt,
            namespace: info.namespace.clone(),
            task_queue: info.task_queue.clone(),
            workflow_type: info.workflow_type.clone(),
            workflow_execution: info.execution.clone(),
            scheduled_time: self.scheduled,
            started_time: self.scheduled,
            deadline: closes,
            heartbeat_timeout: Duration::ZERO,
            is_local: true,
            heartbeat_details: None,
        };
        let cancel = self.cancel.child_token();
        let (input, limits) = (self.input.clone(), limits.cloned());
        tokio::spawn(async move {
            let slot = async {
                match &limits {
                    Some(limits) => limits.slot().await,
                    None => None,
                }
            };
            let _slot = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    let result = Err(Error::canceled(None));
                    let _ = events.send(LocalEvent::Finished { id, result });
                    return;
                }
                slot = slot => slot,
            };
            // Waiting for a slot does not take from the time of the attempt.
            info.started_time = Utc::now();
            let deadline = plus(info.started_time, to_start).min(closes);
            info.deadline = expires.map_or(deadline, |expires| deadline.min(expires));
            let left = (info.deadline - info.started_time).to_std();
            let deadline = tokio::time::Instant::now() + left.unwrap_or_default();
            let context = ActivityContext {
                info,
                cancel: cancel.clone(),
                heartbeat: None,
            };
            // A task of its own, so that a panic does not reach the workflow, and so that an
            // activity that ignores its cancellation does not hold up the workflow.
            let run = tokio::spawn(activity(context, input));
            let result = tokio::select! {
                biased;
                result = run => result.unwrap_or_else(|error| Err(panicked(error))),
                () = cancel.cancelled() => Err(Error::canceled(None)),
                () = tokio::time::sleep_until(deadline) => {
                    cancel.cancel();
                    if !to_close.is_zero() && Utc::now() > closes {
                        let message = "deadline exceeded";
                        Err(Error::timeout(message, TimeoutType::ScheduleToClose))
                    } else {
                        Err(Error::timeout("deadline exceeded", TimeoutType::StartToClose))
                    }
                }
            };
            let _ = events.send(LocalEvent::Finished { id, result });
        });
    }
}

/// How many local activities a worker runs at once, and how many it starts in a second.
pub(crate) struct LocalLimits {
    slots: Arc<Semaphore>,
    limiter: SimpleRateLimiter,
}

impl LocalLimits {
    pub fn new(slots: usize, per_second: f64) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots)),
            limiter: SimpleRateLimiter::new(per_second, 1),
        }
    }

    async fn slot(&self) -> Option<OwnedSemaphorePermit> {
        let slot = self.slots.clone().acquire_owned().await.ok();
        // A burst of one is always enough for one.
        let _ = self.limiter.wait_n(1, None).await;
        slot
    }
}

type Events = UnboundedSender<LocalEvent>;

pub(crate) fn panicked(error: tokio::task::JoinError) -> Error {
    let message = match error.try_into_panic() {
        Ok(panic) => panic_message(&*panic),
        Err(error) => error.to_string(),
    };
    Error::application(message, "PanicError", false)
}

pub(crate) fn panic_message(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().map(String::as_str);
    let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
    text.unwrap_or("unknown panic").to_owned()
}

/// Starts the local activities that the workflow asked for since the last call.
pub(crate) fn start_new(
    env: &mut Env,
    registry: &Arc<Registry>,
    limits: Option<&Arc<LocalLimits>>,
    events: &Events,
) {
    for task in env.local.iter_mut().filter(|task| !task.started) {
        task.started = true;
        task.scheduled = Utc::now();
        task.attempt(
            &env.info,
            registry.find_activity(&task.activity_type),
            limits,
            events,
        );
    }
}

/// Runs an activity again after its backoff.
pub(crate) fn start_again(
    env: &mut Env,
    id: &str,
    registry: &Arc<Registry>,
    limits: Option<&Arc<LocalLimits>>,
    events: &Events,
) {
    if let Some(task) = env.local.iter_mut().find(|task| task.id == id) {
        task.attempt += 1;
        task.attempt(
            &env.info,
            registry.find_activity(&task.activity_type),
            limits,
            events,
        );
    }
}

fn backoff(
    policy: &RetryPolicy,
    attempt: i32,
    error: &Error,
    now: DateTime<Utc>,
    expires: Option<DateTime<Utc>>,
) -> Option<Duration> {
    if !error.is_retryable(&policy.non_retryable_error_types)
        || policy.maximum_attempts > 0 && attempt >= policy.maximum_attempts
    {
        return None;
    }
    let interval = error.next_retry_delay().unwrap_or_else(|| {
        let initial = from_proto_duration(policy.initial_interval.as_ref());
        let maximum = from_proto_duration(policy.maximum_interval.as_ref());
        let factor = math::powi(policy.backoff_coefficient, i64::from(attempt) - 1);
        let interval = Duration::from_nanos_f64(initial.0 as f64 * factor);
        if maximum > Duration::ZERO && (interval <= Duration::ZERO || interval > maximum) {
            maximum
        } else {
            interval
        }
    });
    let expired = expires.is_some_and(|expires| plus(now, interval) > expires);
    (interval > Duration::ZERO && !expired).then_some(interval)
}

/// `replay_time` moves on with the clock while local activities run.
pub(crate) fn elapsed_time(from: DateTime<Utc>, since: Instant) -> DateTime<Utc> {
    plus(from, since.elapsed().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_need_a_timeout_and_get_defaults() {
        assert!(validate(LocalActivityOptions::default()).is_err());
        let options = LocalActivityOptions {
            start_to_close: Duration::from_secs(5),
            ..Default::default()
        };
        let options = validate(options).unwrap();
        assert_eq!(options.schedule_to_close, Duration::from_secs(5));
        let policy = options.retry_policy.unwrap();
        assert_eq!(
            from_proto_duration(policy.maximum_interval.as_ref()),
            Duration::from_secs(100)
        );
    }

    #[test]
    fn retries_back_off_until_they_expire() {
        let options = LocalActivityOptions {
            schedule_to_close: Duration::from_secs(60),
            ..Default::default()
        };
        let policy = validate(options).unwrap().retry_policy.unwrap();
        let now = Utc::now();
        let expires = Some(plus(now, Duration::from_secs(60)));
        let error = Error::application("x", "", false);
        let after = |attempt| backoff(&policy, attempt, &error, now, expires);
        assert_eq!(after(1), Some(Duration::from_secs(1)));
        assert_eq!(after(5), Some(Duration::from_secs(16)));
        assert_eq!(after(7), None);
        let last = Error::application("x", "", true);
        assert_eq!(backoff(&policy, 1, &last, now, expires), None);
    }
}
