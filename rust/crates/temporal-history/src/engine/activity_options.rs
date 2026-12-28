//! Changes of some options of a pending activity (`updateactivityoptions` and
//! `common/activityoptions`).
use std::collections::BTreeSet;

use prost_types::FieldMask;
use temporal_common::retry_policy;
use temporal_proto::temporal::api::activity::v1::ActivityOptions;
use temporal_proto::temporal::api::command::v1::ScheduleActivityTaskCommandAttributes;
use temporal_proto::temporal::api::common::v1::{Priority, RetryPolicy};
use temporal_proto::temporal::api::history::v1::ActivityTaskScheduledEventAttributes;
use temporal_proto::temporal::api::session::v1::ActivitySessionOptions;
use temporal_proto::temporal::api::session::v1::activity_session_options::Placement;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;

use super::command_attributes;
use super::commands::Limits;
use crate::error::{Error, Result};
use crate::time::Duration;
use crate::workflow::mutable_state::{MutableState, is_session_activity};

/// The paths of a field mask in camel case.
pub(super) struct Fields(BTreeSet<String>);

fn camel_case(name: &str) -> String {
    let mut words = name.split('_');
    let mut result = String::new();
    let mut first = words.next().unwrap_or_default().chars();
    result.extend(first.next().map(|c| c.to_ascii_lowercase()));
    result.extend(first);
    for word in words {
        let mut letters = word.chars();
        result.extend(letters.next().map(|c| c.to_ascii_uppercase()));
        result.push_str(&letters.as_str().to_lowercase());
    }
    result
}

impl Fields {
    pub(super) fn new(mask: &FieldMask) -> Self {
        let camel_case = |path: &String| {
            let names: Vec<_> = path.split('.').map(camel_case).collect();
            names.join(".")
        };
        Self(mask.paths.iter().map(camel_case).collect())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn paths(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(String::as_str)
    }

    pub(super) fn has(&self, path: &str) -> bool {
        self.0.contains(path)
    }
}

/// `MergeActivityOptions`.
pub(super) fn merge(
    into: &mut ActivityOptions,
    from: &ActivityOptions,
    fields: &Fields,
) -> Result<()> {
    let absent =
        |name: &'static str| move || Error::invalid_argument(format!("{name} is not provided"));
    if fields.has("taskQueue.name") {
        let queue = from.task_queue.as_ref().ok_or_else(absent("TaskQueue"))?;
        let name = &mut into.task_queue.get_or_insert_default().name;
        name.clone_from(&queue.name);
    }
    if fields.has("scheduleToCloseTimeout") {
        into.schedule_to_close_timeout = from.schedule_to_close_timeout;
    }
    if fields.has("scheduleToStartTimeout") {
        into.schedule_to_start_timeout = from.schedule_to_start_timeout;
    }
    if fields.has("startToCloseTimeout") {
        into.start_to_close_timeout = from.start_to_close_timeout;
    }
    if fields.has("heartbeatTimeout") {
        into.heartbeat_timeout = from.heartbeat_timeout;
    }
    if fields.has("priority") {
        into.priority.clone_from(&from.priority);
    }
    type Field<T> = (&'static str, fn(&mut T, &T));
    let priority_fields: [Field<Priority>; 3] = [
        ("priority.priorityKey", |into, from| {
            into.priority_key = from.priority_key;
        }),
        ("priority.fairnessKey", |into, from| {
            into.fairness_key.clone_from(&from.fairness_key);
        }),
        ("priority.fairnessWeight", |into, from| {
            into.fairness_weight = from.fairness_weight;
        }),
    ];
    for (_, copy) in priority_fields.iter().filter(|(path, _)| fields.has(path)) {
        let priority = from.priority.as_ref().ok_or_else(absent("Priority"))?;
        copy(into.priority.get_or_insert_default(), priority);
    }
    if fields.has("retryPolicy") {
        let policy = from.retry_policy.as_ref();
        into.retry_policy = Some(policy.ok_or_else(absent("RetryPolicy"))?.clone());
    }
    let policy_fields: [Field<RetryPolicy>; 4] = [
        ("retryPolicy.initialInterval", |into, from| {
            into.initial_interval = from.initial_interval;
        }),
        ("retryPolicy.backoffCoefficient", |into, from| {
            into.backoff_coefficient = from.backoff_coefficient;
        }),
        ("retryPolicy.maximumInterval", |into, from| {
            into.maximum_interval = from.maximum_interval;
        }),
        ("retryPolicy.maximumAttempts", |into, from| {
            into.maximum_attempts = from.maximum_attempts;
        }),
    ];
    for (_, copy) in policy_fields.iter().filter(|(path, _)| fields.has(path)) {
        let policy = from.retry_policy.as_ref();
        let policy = policy.ok_or_else(absent("RetryPolicy"))?;
        copy(into.retry_policy.get_or_insert_default(), policy);
    }
    if fields.has("startDelay") {
        into.start_delay = from.start_delay;
    }
    Ok(())
}

pub(super) fn current(ai: &ActivityInfo) -> ActivityOptions {
    ActivityOptions {
        task_queue: Some(TaskQueue {
            name: ai.task_queue.clone(),
            ..Default::default()
        }),
        schedule_to_close_timeout: ai.schedule_to_close_timeout,
        schedule_to_start_timeout: ai.schedule_to_start_timeout,
        start_to_close_timeout: ai.start_to_close_timeout,
        heartbeat_timeout: ai.heartbeat_timeout,
        priority: ai.priority.clone(),
        retry_policy: Some(RetryPolicy {
            initial_interval: ai.retry_initial_interval,
            backoff_coefficient: ai.retry_backoff_coefficient,
            maximum_interval: ai.retry_maximum_interval,
            maximum_attempts: ai.retry_maximum_attempts,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The options of the activity after the change of `fields`. Checks them like those of a new
/// activity.
pub(super) fn changed(
    state: &MutableState,
    ai: &ActivityInfo,
    from: &ActivityOptions,
    fields: &Fields,
    limits: &Limits,
) -> Result<ActivityOptions> {
    let mut options = current(ai);
    merge(&mut options, from, fields)?;
    if fields.0.iter().any(|path| path.starts_with("retryPolicy.")) {
        retry_policy::validate(options.retry_policy.as_mut())?;
    }
    let mut command = ScheduleActivityTaskCommandAttributes {
        activity_id: ai.activity_id.clone(),
        activity_type: ai.activity_type.clone(),
        task_queue: options.task_queue.take(),
        schedule_to_close_timeout: options.schedule_to_close_timeout,
        schedule_to_start_timeout: options.schedule_to_start_timeout,
        start_to_close_timeout: options.start_to_close_timeout,
        heartbeat_timeout: options.heartbeat_timeout,
        session_options: is_session_activity(ai).then_some(ActivitySessionOptions {
            placement: Some(Placement::WorkflowSession(())),
        }),
        ..Default::default()
    };
    // An activity from before the binding to a single-session worker may stay on its queue.
    let needs_session = fields.has("taskQueue.name") && state.has_exclusive_binding();
    let queue = &state.execution_info().task_queue;
    let run_timeout = Duration::ZERO;
    command_attributes::embedded_activity(&mut command, limits, queue, run_timeout, needs_session)?;
    options.task_queue = command.task_queue;
    options.schedule_to_close_timeout = command.schedule_to_close_timeout;
    options.schedule_to_start_timeout = command.schedule_to_start_timeout;
    options.start_to_close_timeout = command.start_to_close_timeout;
    options.heartbeat_timeout = command.heartbeat_timeout;
    Ok(options)
}

pub(super) fn original(scheduled: &ActivityTaskScheduledEventAttributes) -> ActivityOptions {
    let queue = scheduled.task_queue.as_ref();
    ActivityOptions {
        task_queue: Some(TaskQueue {
            name: queue.map_or_else(String::new, |queue| queue.name.clone()),
            ..Default::default()
        }),
        schedule_to_close_timeout: scheduled.schedule_to_close_timeout,
        schedule_to_start_timeout: scheduled.schedule_to_start_timeout,
        start_to_close_timeout: scheduled.start_to_close_timeout,
        heartbeat_timeout: scheduled.heartbeat_timeout,
        priority: scheduled.priority.clone(),
        retry_policy: scheduled.retry_policy.clone(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::to_proto_duration;

    fn fields(paths: &[&str]) -> Fields {
        Fields::new(&FieldMask {
            paths: paths.iter().map(|path| (*path).to_owned()).collect(),
        })
    }

    #[test]
    fn field_masks_use_camel_case() {
        let fields = fields(&[
            "task_queue.name",
            "HeartbeatTimeout",
            "retryPolicy.maximum_attempts",
            "a_LONG__word",
        ]);
        let paths: Vec<_> = fields.0.iter().map(String::as_str).collect();
        assert_eq!(
            paths,
            [
                "aLongWord",
                "heartbeatTimeout",
                "retryPolicy.maximumAttempts",
                "taskQueue.name"
            ]
        );
    }

    #[test]
    fn only_the_fields_of_the_mask_change() {
        let second = Some(to_proto_duration(Duration::from_secs(1)));
        let from = ActivityOptions {
            task_queue: Some(TaskQueue {
                name: "new".into(),
                normal_name: "ignored".into(),
                ..Default::default()
            }),
            heartbeat_timeout: second,
            start_to_close_timeout: second,
            priority: Some(Priority {
                priority_key: 2,
                fairness_key: "ignored".into(),
                ..Default::default()
            }),
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 7,
                backoff_coefficient: 9.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut options = ActivityOptions::default();
        let paths = [
            "task_queue.name",
            "heartbeat_timeout",
            "priority.priority_key",
            "retry_policy.maximum_attempts",
        ];
        merge(&mut options, &from, &fields(&paths)).unwrap();
        let expected = ActivityOptions {
            task_queue: Some(TaskQueue {
                name: "new".into(),
                ..Default::default()
            }),
            heartbeat_timeout: second,
            priority: Some(Priority {
                priority_key: 2,
                ..Default::default()
            }),
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 7,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(options, expected);

        // Only the whole priority can be removed.
        let nothing = ActivityOptions::default();
        merge(&mut options, &nothing, &fields(&["priority"])).unwrap();
        assert_eq!(options.priority, None);
        for path in ["priority.fairness_key", "retry_policy", "task_queue.name"] {
            let error = merge(&mut options, &nothing, &fields(&[path])).unwrap_err();
            assert!(error.to_string().contains("is not provided"), "{error}");
        }
    }
}
