use super::*;
use crate::tasks::TaskKind;
use crate::time::{add, from_proto_duration};
use crate::workflow::retry::{is_retryable, requested_delay};
use temporal_common::backoff::exponential_retry_interval;
use temporal_common::failure::{server, truncate};
use temporal_persistence::serialization::encode;

pub(super) fn backoff(
    root: &a::ActivityState,
    count: i32,
    failure: &Failure,
    now: Time,
) -> std::result::Result<Duration, RetryState> {
    let policy = root
        .retry_policy
        .as_ref()
        .ok_or(RetryState::RetryPolicyNotSet)?;
    if root.status() == Phase::CancelRequested {
        return Err(RetryState::CancelRequested);
    }
    if !is_retryable(Some(failure), &policy.non_retryable_error_types) {
        return Err(RetryState::NonRetryableFailure);
    }
    if policy.maximum_attempts > 0 && count >= policy.maximum_attempts {
        return Err(RetryState::MaximumAttemptsReached);
    }
    let delay = requested_delay(Some(failure))
        .filter(|value| *value > Duration::ZERO)
        .unwrap_or_else(|| exponential_retry_interval(policy, count));
    let timeout = from_proto_duration(root.schedule_to_close_timeout.as_ref());
    let first = add(
        time_value(root.schedule_time.as_ref()),
        from_proto_duration(root.start_delay.as_ref()),
    );
    if !timeout.is_zero() && add(now, delay) >= add(first, timeout) {
        return Err(RetryState::Timeout);
    }
    Ok(delay)
}

fn dispatch_type() -> u32 {
    temporal_chasm::type_id::generate_type_id("activity.dispatch")
}

impl MutableState {
    pub(super) fn schedule_standalone_retry(
        &mut self,
        mut root: a::ActivityState,
        mut attempt: a::ActivityAttemptState,
        mut failure: Failure,
        identity: String,
        delay: Duration,
        now: Time,
    ) -> Result<()> {
        let due = add(now, delay);
        root.status = Phase::Scheduled as i32;
        attempt.count = attempt
            .count
            .checked_add(1)
            .ok_or_else(|| Error::internal("attempt overflow"))?;
        attempt.stamp = attempt
            .stamp
            .checked_add(1)
            .ok_or_else(|| Error::internal("stamp overflow"))?;
        attempt.complete_time = Some(to_proto_timestamp(now));
        attempt.dispatch_time = Some(to_proto_timestamp(due));
        attempt.current_retry_interval = Some(to_proto_duration(delay));
        attempt.current_retry_interval_source =
            if requested_delay(Some(&failure)).is_some_and(|delay| delay > Duration::ZERO) {
                a::ActivityRetryIntervalSource::WorkerOverride
            } else {
                a::ActivityRetryIntervalSource::RetryPolicy
            } as i32;
        attempt.last_worker_identity = identity;
        let limit = self.settings.activity_failure_size_limit_error;
        if failure.encoded_len() > limit {
            let mut replacement = server("Failure exceeds size limit.", false);
            replacement.cause = Some(Box::new(truncate(&failure, limit)));
            failure = replacement;
        }
        attempt.last_failure_details = Some(a::activity_attempt_state::LastFailureDetails {
            time: attempt.complete_time,
            failure: Some(failure),
        });
        self.activity_node("", Some(archetype()), &root);
        self.activity_node("LastAttempt", None, &attempt);
        let node = self.chasm_nodes.get_mut("").expect("activity root");
        let transition = node.metadata.last_update_versioned_transition;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
            return Err(Error::internal("missing activity component"));
        };
        attrs
            .pure_tasks
            .retain(|task| task.type_id != start_timer() && task.type_id != heartbeat_timer());
        attrs
            .side_effect_tasks
            .retain(|task| task.type_id != dispatch_type());
        attrs.side_effect_tasks.push(PureTask {
            type_id: dispatch_type(),
            scheduled_time: attempt.dispatch_time,
            data: Some(
                encode(&a::ActivityDispatchTask {
                    stamp: attempt.stamp,
                    dispatch_reason: a::DispatchReason::Retry as i32,
                    start_delay_bucket: a::StartDelayBucket::None as i32,
                })
                .into(),
            ),
            versioned_transition: transition,
            versioned_transition_offset: 1,
            physical_task_status: 1,
            ..Default::default()
        });
        self.add_task(self.new_task(
            due,
            TaskKind::ChasmPure {
                archetype_id: archetype(),
            },
        ));
        Ok(())
    }

    pub(crate) fn dispatch_standalone_retry(&mut self, fire: Time) -> Result<bool> {
        if !self.is_running()
            || self.activity_data::<a::ActivityState>("")?.status() != Phase::Scheduled
        {
            return Ok(false);
        }
        let attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
        let due = time_value(attempt.dispatch_time.as_ref());
        if attempt.current_retry_interval.is_none() || due > fire {
            return Ok(false);
        }
        let Some(Attributes::ComponentAttributes(attrs)) =
            self.chasm_nodes[""].metadata.attributes.as_ref()
        else {
            return Err(Error::internal("missing activity component"));
        };
        let Some(data) = attrs
            .side_effect_tasks
            .iter()
            .find(|task| {
                task.type_id == dispatch_type() && task.scheduled_time == attempt.dispatch_time
            })
            .and_then(|task| task.data.as_ref())
        else {
            return Ok(false);
        };
        let dispatch = a::ActivityDispatchTask::decode(data.data.as_ref())
            .map_err(|err| Error::internal(err.to_string()))?;
        if dispatch.stamp != attempt.stamp || dispatch.dispatch_reason() != a::DispatchReason::Retry
        {
            return Ok(false);
        }
        if self.now() < due {
            return Err(Error::unavailable("standalone retry not due"));
        }
        self.enqueue_standalone_dispatch(attempt.stamp, true)?;
        Ok(true)
    }
}
