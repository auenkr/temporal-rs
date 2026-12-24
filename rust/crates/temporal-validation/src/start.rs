//! The request that starts a workflow in the history service (`CreateHistoryStartWorkflowRequest` in
//! `common/util.go`).

use chrono::{DateTime, SubsecRound, Utc};
use temporal_common::{
    backoff::cron,
    clock,
    go::Duration,
    timestamp::{from_proto_duration, to_proto_duration, to_proto_timestamp},
};
use temporal_proto::temporal::{
    api::{enums::v1::ContinueAsNewInitiator, workflowservice::v1::StartWorkflowExecutionRequest},
    server::api::{
        historyservice::v1 as history,
        workflow::v1::{ParentExecutionInfo, RootExecutionInfo},
    },
};

/// Converts a valid request. The failure and the result of the previous run move out of it, so that
/// they are not sent twice.
pub fn history_request(
    namespace_id: String,
    mut request: StartWorkflowExecutionRequest,
    parent: Option<ParentExecutionInfo>,
    root: Option<RootExecutionInfo>,
    now: DateTime<Utc>,
) -> history::StartWorkflowExecutionRequest {
    let propagation = request.time_skipping_state_propagation;
    let skipped = propagation.and_then(|propagation| propagation.initial_skipped_duration);
    let now = clock::add(now, from_proto_duration(skipped.as_ref()));

    let has_cron = !request.cron_schedule.is_empty();
    let start_delay = request.workflow_start_delay;
    let backoff = if from_proto_duration(start_delay.as_ref()) > Duration::ZERO {
        start_delay
    } else {
        let backoff = cron::next_backoff(&request.cron_schedule, now, now);
        let backoff = backoff.unwrap_or(Duration::ZERO).max(Duration::ZERO);
        Some(to_proto_duration(backoff))
    };
    let timeout = from_proto_duration(request.workflow_execution_timeout.as_ref());
    let expiration = (timeout > Duration::ZERO)
        .then(|| to_proto_timestamp(clock::add(now, timeout).round_subsecs(3)));
    let initiator = if has_cron {
        ContinueAsNewInitiator::CronSchedule
    } else {
        ContinueAsNewInitiator::Unspecified
    };
    history::StartWorkflowExecutionRequest {
        namespace_id,
        attempt: 1,
        parent_execution_info: parent,
        root_execution_info: root,
        first_workflow_task_backoff: backoff,
        workflow_execution_expiration_time: expiration,
        continue_as_new_initiator: initiator.into(),
        continued_failure: request.continued_failure.take(),
        last_completion_result: request.last_completion_result.take(),
        versioning_override: request.versioning_override.clone(),
        time_skipping_state_propagation: propagation,
        start_request: Some(request),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use prost_types::{Duration as ProtoDuration, Timestamp};
    use temporal_proto::temporal::api::{
        common::v1::{Payloads, TimeSkippingStatePropagation},
        failure::v1::Failure,
    };

    use super::*;

    fn seconds(seconds: i64) -> Option<ProtoDuration> {
        Some(ProtoDuration { seconds, nanos: 0 })
    }

    fn convert(request: StartWorkflowExecutionRequest) -> history::StartWorkflowExecutionRequest {
        let now = "2024-01-01T00:00:30.0005Z".parse().unwrap();
        history_request("id".into(), request, None, None, now)
    }

    #[test]
    fn moves_the_outcome_of_the_previous_run() {
        let request = convert(StartWorkflowExecutionRequest {
            workflow_id: "workflow".into(),
            continued_failure: Some(Failure::default()),
            last_completion_result: Some(Payloads::default()),
            ..Default::default()
        });
        assert_eq!(request.namespace_id, "id");
        assert_eq!(request.attempt, 1);
        assert_eq!(request.continue_as_new_initiator, 0);
        assert_eq!(request.first_workflow_task_backoff, seconds(0));
        assert_eq!(request.workflow_execution_expiration_time, None);
        assert_eq!(request.continued_failure, Some(Failure::default()));
        assert_eq!(request.last_completion_result, Some(Payloads::default()));
        let start = request.start_request.unwrap();
        assert_eq!(start.workflow_id, "workflow");
        assert_eq!(start.continued_failure, None);
        assert_eq!(start.last_completion_result, None);
    }

    #[test]
    fn computes_times() {
        let request = convert(StartWorkflowExecutionRequest {
            cron_schedule: "* * * * *".into(),
            workflow_execution_timeout: seconds(10),
            ..Default::default()
        });
        let initiator = request.continue_as_new_initiator();
        assert_eq!(initiator, ContinueAsNewInitiator::CronSchedule);
        // 29.9995 seconds, rounded up.
        assert_eq!(request.first_workflow_task_backoff, seconds(30));
        // Half a millisecond is rounded up as well.
        let expected = Timestamp {
            seconds: 1_704_067_240,
            nanos: 1_000_000,
        };
        assert_eq!(request.workflow_execution_expiration_time, Some(expected));

        let request = convert(StartWorkflowExecutionRequest {
            workflow_start_delay: seconds(5),
            ..Default::default()
        });
        assert_eq!(request.first_workflow_task_backoff, seconds(5));
    }

    #[test]
    fn counts_skipped_time() {
        let propagation = TimeSkippingStatePropagation {
            initial_skipped_duration: seconds(20),
            ..Default::default()
        };
        let request = convert(StartWorkflowExecutionRequest {
            cron_schedule: "* * * * *".into(),
            workflow_execution_timeout: seconds(10),
            time_skipping_state_propagation: Some(propagation),
            ..Default::default()
        });
        assert_eq!(request.time_skipping_state_propagation, Some(propagation));
        assert_eq!(request.first_workflow_task_backoff, seconds(10));
        let expiration = request.workflow_execution_expiration_time.unwrap();
        assert_eq!(expiration.seconds, 1_704_067_260);
    }
}
