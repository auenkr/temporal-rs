//! Tokens that workers return to complete a task.
//!
//! The tokens are the messages in `temporal.server.api.token.v1` in their protobuf encoding, so
//! use `prost::Message` to read and write them.

use temporal_proto::temporal::server::api::{
    persistence::v1::WorkflowExecutionInfo, token::v1::Task,
};

/// Makes the token of the workflow task that is running according to `info`.
pub fn rebuild_workflow_task_token(
    namespace_id: &str,
    workflow_id: &str,
    run_id: &str,
    info: &WorkflowExecutionInfo,
) -> Result<Task, &'static str> {
    if info.workflow_task_started_event_id == 0 {
        return Err("workflow task has not started");
    }
    let Some(clock) = info.workflow_task_started_clock.clone() else {
        return Err("workflow task started clock is missing");
    };
    if namespace_id.is_empty() || workflow_id.is_empty() || run_id.is_empty() {
        return Err("workflow task token requires a namespace ID, workflow ID, and run ID");
    }
    if info.workflow_task_scheduled_event_id == 0 {
        return Err("workflow task scheduled event ID is missing");
    }
    let Some(started_time) = info.workflow_task_started_time else {
        return Err("workflow task started time is missing");
    };
    if info.workflow_task_attempt <= 0 {
        return Err("workflow task attempt is missing");
    }
    Ok(Task {
        namespace_id: namespace_id.into(),
        workflow_id: workflow_id.into(),
        run_id: run_id.into(),
        scheduled_event_id: info.workflow_task_scheduled_event_id,
        started_event_id: info.workflow_task_started_event_id,
        started_time: Some(started_time),
        attempt: info.workflow_task_attempt,
        clock: Some(clock),
        version: info.workflow_task_version,
        ..Default::default()
    })
}

/// Identifies a task in the reports of workers.
pub fn workflow_worker_task_id(
    namespace_id: &str,
    run_id: &str,
    scheduled_event_id: i64,
) -> String {
    format!("workflow/{namespace_id}/{run_id}/{scheduled_event_id}")
}

/// Identifies a task in the reports of workers.
pub fn activity_worker_task_id(
    namespace_id: &str,
    run_id: &str,
    scheduled_event_id: i64,
) -> String {
    format!("activity/{namespace_id}/{run_id}/{scheduled_event_id}")
}

/// Identifies a task in the reports of workers.
pub fn query_worker_task_id(namespace_id: &str, task_id: &str) -> String {
    format!("query/{namespace_id}/{task_id}")
}

/// Identifies a task in the reports of workers.
pub fn nexus_worker_task_id(namespace_id: &str, task_id: &str) -> String {
    format!("nexus/{namespace_id}/{task_id}")
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::server::api::clock::v1::VectorClock;

    use super::*;

    #[test]
    fn rebuilds_started_tasks() {
        let mut info = WorkflowExecutionInfo {
            workflow_task_scheduled_event_id: 2,
            workflow_task_started_event_id: 3,
            workflow_task_started_time: Some(Default::default()),
            workflow_task_started_clock: Some(VectorClock::default()),
            workflow_task_attempt: 1,
            workflow_task_version: 4,
            ..Default::default()
        };
        let token = rebuild_workflow_task_token("ns", "wf", "run", &info).unwrap();
        assert_eq!((token.scheduled_event_id, token.started_event_id), (2, 3));
        assert_eq!((token.attempt, token.version), (1, 4));
        assert!(rebuild_workflow_task_token("ns", "wf", "", &info).is_err());
        info.workflow_task_started_event_id = 0;
        assert_eq!(
            rebuild_workflow_task_token("ns", "wf", "run", &info),
            Err("workflow task has not started")
        );
    }

    #[test]
    fn worker_task_ids() {
        assert_eq!(
            workflow_worker_task_id("ns", "run", 42),
            "workflow/ns/run/42"
        );
        assert_eq!(
            activity_worker_task_id("ns", "run", 42),
            "activity/ns/run/42"
        );
        assert_eq!(query_worker_task_id("ns", "id"), "query/ns/id");
        assert_eq!(nexus_worker_task_id("ns", "id"), "nexus/ns/id");
    }
}
