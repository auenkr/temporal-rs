//! Metrics about activity attempts: the activity part of `workflow/metrics.go`, and those that Go
//! records in `UpdateActivityProgress` and the history builder.

use std::sync::Arc;

use prost::Message;
use temporal_common::enums::GoEnum;
use temporal_common::metrics::defs::{self, names};
use temporal_common::metrics::tags::{self, Tag};
use temporal_common::metrics::{CounterDef, Handler};
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_proto::temporal::api::enums::v1::{TaskQueueType, TimeoutType, VersioningBehavior};
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;
use temporal_worker_versioning::Version;

use super::mutable_state::MutableState;
use crate::time::{Duration, Time, is_zero, sub, time_value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Succeeded,
    Failed,
    Canceled,
    TimedOut(TimeoutType),
}

/// What the metrics say about an attempt. A retry or completion drops this from the state.
#[derive(Clone, Debug)]
pub(crate) struct Attempt {
    namespace: String,
    task_queue: String,
    workflow_type: String,
    activity_type: String,
    behavior: VersioningBehavior,
    version: Version,
    started: Time,
    first_scheduled: Time,
    /// The activity's times are not comparable with the shard's clock.
    skipped_time: bool,
}

/// An attempt that has timed out, and whether that ended the activity.
#[derive(Clone, Debug)]
pub(crate) struct TimedOut {
    pub info: Attempt,
    pub timeout_type: TimeoutType,
    pub attempt: i32,
    pub closed: bool,
}

impl Attempt {
    /// `version` is that of the worker that ran the attempt.
    pub(crate) fn new(
        state: &MutableState,
        ai: &ActivityInfo,
        activity_type: &str,
        version: Option<Version>,
    ) -> Self {
        Self {
            namespace: state.namespace().name().to_owned(),
            task_queue: ai.task_queue.clone(),
            workflow_type: state.execution_info().workflow_type_name.clone(),
            activity_type: activity_type.to_owned(),
            behavior: state.effective_versioning_behavior(),
            version: version.unwrap_or_default(),
            started: time_value(ai.started_time.as_ref()),
            first_scheduled: time_value(ai.first_scheduled_time.as_ref()),
            skipped_time: state.skipped() != Duration::ZERO,
        }
    }

    /// `RecordActivityCompletionMetrics`. `closed` means that no attempt follows.
    pub(crate) fn record(
        &self,
        metrics: &Handler,
        config: &Arc<Collection>,
        now: Time,
        operation: &str,
        outcome: Outcome,
        closed: bool,
    ) {
        let by_build_id = keys::METRICS_BREAKDOWN_BY_BUILD_ID.get(config).value((
            &self.namespace,
            &self.task_queue,
            TaskQueueType::Activity,
        ));
        // Go asks with the workflow type here.
        let by_task_queue = keys::METRICS_BREAKDOWN_BY_TASK_QUEUE.get(config).value((
            &self.namespace,
            &self.task_queue,
            TaskQueueType::Workflow,
        ));
        let task_queue: &str = if by_task_queue {
            &self.task_queue
        } else {
            names::OMITTED
        };
        let scope = metrics.with_tags(&[
            tags::operation(operation),
            tags::workflow_type(&self.workflow_type),
            tags::activity_type(&self.activity_type),
            tags::versioning_behavior(self.behavior),
            tags::worker_deployment_name(&self.version.deployment_name, by_build_id),
            tags::worker_deployment_build_id(&self.version.build_id, by_build_id),
            tags::namespace(&self.namespace),
            tags::unsafe_task_queue(task_queue),
        ]);
        if !self.skipped_time {
            if !matches!(outcome, Outcome::TimedOut(_))
                && !is_zero(self.started)
                && self.started <= now
            {
                let latency = sub(now, self.started);
                defs::ACTIVITY_E2_E_LATENCY.with(&scope).record(latency);
                defs::ACTIVITY_START_TO_CLOSE_LATENCY
                    .with(&scope)
                    .record(latency);
            }
            if closed && !is_zero(self.first_scheduled) {
                defs::ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY
                    .with(&scope)
                    .record(sub(now, self.first_scheduled));
            }
        }
        let count = |metric: CounterDef, tags: &[Tag]| metric.with(&scope).record_with(1, tags);
        match outcome {
            Outcome::Succeeded => count(defs::ACTIVITY_SUCCESS, &[]),
            Outcome::Canceled => count(defs::ACTIVITY_CANCEL, &[]),
            Outcome::Failed => {
                count(defs::ACTIVITY_TASK_FAIL, &[]);
                if closed {
                    count(defs::ACTIVITY_FAIL, &[]);
                }
            }
            Outcome::TimedOut(timeout_type) => {
                let tag = [Tag::new(tags::TIMEOUT_TYPE, timeout_type.go_name())];
                count(defs::ACTIVITY_TASK_TIMEOUT, &tag);
                if closed {
                    count(defs::ACTIVITY_TIMEOUT, &tag);
                }
            }
        }
    }
}

impl TimedOut {
    pub(crate) fn record(&self, metrics: &Handler, config: &Arc<Collection>, now: Time) {
        let operation = names::TIMER_ACTIVE_TASK_ACTIVITY_TIMEOUT_SCOPE;
        let outcome = Outcome::TimedOut(self.timeout_type);
        self.info
            .record(metrics, config, now, operation, outcome, self.closed);
        if !self.closed {
            return;
        }
        let metric = match self.timeout_type {
            TimeoutType::ScheduleToStart => defs::SCHEDULE_TO_START_TIMEOUT_COUNTER,
            TimeoutType::ScheduleToClose => defs::SCHEDULE_TO_CLOSE_TIMEOUT_COUNTER,
            TimeoutType::StartToClose => defs::START_TO_CLOSE_TIMEOUT_COUNTER,
            TimeoutType::Heartbeat => defs::HEARTBEAT_TIMEOUT_COUNTER,
            TimeoutType::Unspecified => return,
        };
        metric.with(metrics).record_with(
            1,
            &[
                tags::operation(operation),
                tags::namespace(&self.info.namespace),
                tags::versioning_behavior(self.info.behavior),
                tags::first_attempt(self.attempt),
            ],
        );
    }
}

/// Counts the bytes of an activity's input, result, failure or heartbeat details.
pub(crate) fn record_payload(metrics: &Handler, namespace: &str, operation: &str, size: usize) {
    if size > 0 {
        defs::ACTIVITY_PAYLOAD_SIZE.with(metrics).record_with(
            size as i64,
            &[tags::operation(operation), tags::namespace(namespace)],
        );
    }
}

pub(crate) fn record_heartbeat(metrics: &Handler, namespace: &str, details: Option<&Payloads>) {
    let operation = names::HISTORY_RECORD_ACTIVITY_TASK_HEARTBEAT_SCOPE;
    let size = details.map_or(0, Message::encoded_len);
    record_payload(metrics, namespace, operation, size);
    defs::ACTIVITY_HEARTBEAT_COUNT.with(metrics).record_with(
        1,
        &[
            tags::operation(operation),
            tags::namespace(namespace),
            Tag::new("has_details", (size > 0).to_string()),
        ],
    );
}

#[cfg(test)]
mod tests {
    use temporal_common::metrics::Capture;

    use super::*;
    use crate::time::{EPOCH, ZERO};

    fn recorded(attempt: &Attempt, outcome: Outcome, closed: bool) -> Vec<&'static str> {
        let capture = Arc::new(Capture::default());
        let now = EPOCH + chrono::Duration::seconds(9);
        attempt.record(
            &capture.handler(),
            &Collection::noop(),
            now,
            "operation",
            outcome,
            closed,
        );
        let mut names: Vec<_> = capture.recordings().iter().map(|r| r.name).collect();
        names.sort_unstable();
        names
    }

    #[test]
    fn outcomes() {
        let mut attempt = Attempt {
            namespace: "namespace".into(),
            task_queue: "queue".into(),
            workflow_type: "workflow".into(),
            activity_type: "activity".into(),
            behavior: VersioningBehavior::Unspecified,
            version: Version::default(),
            started: EPOCH + chrono::Duration::seconds(5),
            first_scheduled: EPOCH + chrono::Duration::seconds(1),
            skipped_time: false,
        };
        assert_eq!(
            recorded(&attempt, Outcome::Failed, false),
            [
                "activity_end_to_end_latency",
                "activity_start_to_close_latency",
                "activity_task_fail",
            ]
        );
        let timeout = Outcome::TimedOut(TimeoutType::Heartbeat);
        assert_eq!(
            recorded(&attempt, timeout, true),
            [
                "activity_schedule_to_close_latency",
                "activity_task_timeout",
                "activity_timeout",
            ]
        );
        // An activity that is completed by ID before its start has no attempt to measure.
        attempt.started = ZERO;
        assert_eq!(
            recorded(&attempt, Outcome::Succeeded, true),
            ["activity_schedule_to_close_latency", "activity_success"]
        );
        attempt.skipped_time = true;
        assert_eq!(
            recorded(&attempt, Outcome::Canceled, true),
            ["activity_cancel"]
        );
    }
}
