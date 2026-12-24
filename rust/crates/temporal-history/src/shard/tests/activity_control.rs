//! Pauses, resets and new options of activities, and pauses of the whole workflow.

use temporal_proto::temporal::api::activity::v1::ActivityOptions;
use temporal_proto::temporal::api::common::v1::RetryPolicy as ProtoRetryPolicy;
use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::api::workflowservice::v1::{
    pause_activity_request, reset_activity_request, unpause_activity_request,
    update_activity_options_request,
};
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use temporal_proto::temporal::server::api::matchingservice::v1::AddActivityTaskRequest;
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;
use tonic::Code;

use super::workflow_tasks::{Run, activity, message, types};
use super::*;
use crate::error::Error;
use crate::time::{from_proto_duration, to_proto_duration};

impl Run {
    /// A run with a pending activity that has two attempts.
    async fn with_activity() -> Self {
        let mut run = Self::start(None).await;
        let (_, token) = run.poll().await;
        let policy = ProtoRetryPolicy {
            maximum_attempts: 2,
            ..Default::default()
        };
        run.commands(&token, vec![activity(Some(policy))])
            .await
            .unwrap();
        run
    }

    async fn pending_activity(&self) -> ActivityInfo {
        let request = api::DescribeMutableStateRequest {
            namespace_id: LOCAL_NS.into(),
            execution: Some(self.execution.clone()),
            ..Default::default()
        };
        let described = Box::pin(self.api.describe_mutable_state(request)).await;
        let state = described.unwrap().database_mutable_state.unwrap();
        state.activity_infos.into_values().next().unwrap()
    }

    async fn pause_activity(&self, id: &str, request_id: &str) -> Result<(), Error> {
        let request = api::PauseActivityRequest {
            namespace_id: LOCAL_NS.into(),
            frontend_request: Some(frontend::PauseActivityRequest {
                execution: Some(self.execution.clone()),
                activity: Some(pause_activity_request::Activity::Id(id.into())),
                reason: "test".into(),
                request_id: request_id.into(),
                ..Default::default()
            }),
        };
        Box::pin(self.api.pause_activity(request)).await.map(drop)
    }

    async fn unpause_activity(&self, reset_attempts: bool) -> Result<(), Error> {
        let request = api::UnpauseActivityRequest {
            namespace_id: LOCAL_NS.into(),
            frontend_request: Some(frontend::UnpauseActivityRequest {
                execution: Some(self.execution.clone()),
                activity: Some(unpause_activity_request::Activity::Type("activity".into())),
                reset_attempts,
                ..Default::default()
            }),
        };
        Box::pin(self.api.unpause_activity(request)).await.map(drop)
    }

    async fn reset_activity(&self, keep_paused: bool, restore: bool) -> Result<(), Error> {
        let request = api::ResetActivityRequest {
            namespace_id: LOCAL_NS.into(),
            frontend_request: Some(frontend::ResetActivityRequest {
                execution: Some(self.execution.clone()),
                activity: Some(reset_activity_request::Activity::MatchAll(true)),
                keep_paused,
                restore_original_options: restore,
                ..Default::default()
            }),
        };
        Box::pin(self.api.reset_activity(request)).await.map(drop)
    }

    async fn change_options(
        &self,
        options: Option<ActivityOptions>,
        paths: &[&str],
        restore_original: bool,
    ) -> Result<ActivityOptions, Error> {
        let paths = paths.iter().map(|path| (*path).to_owned()).collect();
        let request = api::UpdateActivityOptionsRequest {
            namespace_id: LOCAL_NS.into(),
            update_request: Some(frontend::UpdateActivityOptionsRequest {
                execution: Some(self.execution.clone()),
                activity: Some(update_activity_options_request::Activity::Id("a".into())),
                activity_options: options,
                update_mask: Some(prost_types::FieldMask { paths }),
                restore_original,
                ..Default::default()
            }),
        };
        let response = Box::pin(self.api.update_activity_options(request)).await?;
        Ok(response.activity_options.unwrap())
    }

    async fn pause(&self, request_id: &str) -> Result<(), Error> {
        let request = api::PauseWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            pause_request: Some(frontend::PauseWorkflowExecutionRequest {
                workflow_id: self.execution.workflow_id.clone(),
                run_id: self.execution.run_id.clone(),
                reason: "test".into(),
                request_id: request_id.into(),
                ..Default::default()
            }),
        };
        let paused = Box::pin(self.api.pause_workflow_execution(request)).await;
        paused.map(drop)
    }

    async fn unpause(&self) -> Result<(), Error> {
        let request = api::UnpauseWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            unpause_request: Some(frontend::UnpauseWorkflowExecutionRequest {
                workflow_id: self.execution.workflow_id.clone(),
                ..Default::default()
            }),
        };
        let unpaused = Box::pin(self.api.unpause_workflow_execution(request)).await;
        unpaused.map(drop)
    }

    /// The timer that schedules the activity again.
    fn last_retry(&self) -> Task {
        let timers = self.host.store.tasks(Category::TIMER);
        let mut retries = timers.into_iter();
        let is_retry = |task: &Task| matches!(task.kind, TaskKind::ActivityRetry { .. });
        // The latest task has the highest ID, but tasks are sorted by time.
        let mut last = retries.by_ref().find(is_retry).expect("a retry timer");
        for task in retries.filter(is_retry) {
            if task.task_id > last.task_id {
                last = task;
            }
        }
        last
    }

    async fn retry(&self) -> Option<AddActivityTaskRequest> {
        let task = self.last_retry();
        let request = Box::pin(self.api.prepare_activity_retry(&task)).await;
        request.unwrap()
    }
}

#[tokio::test(start_paused = true)]
async fn a_paused_activity_is_not_started() {
    let run = Run::with_activity().await;
    let first = run.host.store.tasks(Category::TRANSFER).pop().unwrap();
    let error = run.pause_activity("other", "p").await.unwrap_err();
    message(&error, Code::NotFound);
    run.pause_activity("a", "p").await.unwrap();
    // The same request again changes nothing. Another one is refused.
    run.pause_activity("a", "p").await.unwrap();
    let error = run.pause_activity("a", "q").await.unwrap_err();
    let text = message(&error, Code::FailedPrecondition);
    assert_eq!(text, "activity is already paused");
    let paused = run.pending_activity().await;
    assert!(paused.paused);
    assert_eq!(paused.pause_info.unwrap().request_id, "p");
    let transfer = Box::pin(run.api.prepare_activity_transfer(&first)).await;
    assert!(transfer.unwrap().is_none());

    run.unpause_activity(false).await.unwrap();
    let activity = run.pending_activity().await;
    assert!(!activity.paused);
    assert_eq!(activity.pause_info, None);
    // The old task stays invalid. The activity goes to Matching through a timer.
    let transfer = Box::pin(run.api.prepare_activity_transfer(&first)).await;
    assert!(transfer.unwrap().is_none());
    assert_eq!(run.retry().await.unwrap().stamp, activity.stamp);
    // Nothing is paused, which is no error.
    run.unpause_activity(false).await.unwrap();
    assert_eq!(run.pending_activity().await.stamp, activity.stamp);
}

#[tokio::test(start_paused = true)]
async fn a_reset_starts_with_the_first_attempt() {
    let run = Run::with_activity().await;
    let token = run.start_activity().await;
    run.fail_activity(&token, false).await.unwrap();
    assert_eq!(run.pending_activity().await.attempt, 2);
    let old = run.last_retry();
    run.reset_activity(false, false).await.unwrap();
    let activity = run.pending_activity().await;
    assert_eq!(activity.attempt, 1);
    assert!(run.last_retry().task_id > old.task_id);
    let refused = Box::pin(run.api.prepare_activity_retry(&old)).await;
    assert!(refused.unwrap().is_none());
    assert_eq!(run.retry().await.unwrap().stamp, activity.stamp);

    run.pause_activity("a", "p").await.unwrap();
    run.reset_activity(true, false).await.unwrap();
    assert!(run.pending_activity().await.paused);
    run.reset_activity(false, false).await.unwrap();
    assert!(!run.pending_activity().await.paused);
    assert!(run.retry().await.is_some());
}

#[tokio::test(start_paused = true)]
async fn options_change_and_go_back() {
    let run = Run::with_activity().await;
    let first = run.pending_activity().await;
    let seconds = |count| Some(to_proto_duration(Duration::from_secs(count)));
    let options = ActivityOptions {
        start_to_close_timeout: seconds(10),
        heartbeat_timeout: seconds(20),
        schedule_to_start_timeout: seconds(30),
        retry_policy: Some(ProtoRetryPolicy {
            maximum_attempts: 5,
            ..Default::default()
        }),
        ..Default::default()
    };
    let paths = [
        "start_to_close_timeout",
        "heartbeat_timeout",
        "retry_policy.maximum_attempts",
    ];
    let changed = run
        .change_options(Some(options.clone()), &paths, false)
        .await
        .unwrap();
    assert_eq!(changed.start_to_close_timeout, seconds(10));
    // A heartbeat timeout is at most as long as the attempt.
    assert_eq!(changed.heartbeat_timeout, seconds(10));
    assert_eq!(changed.schedule_to_start_timeout, seconds(0));
    assert_eq!(changed.task_queue.unwrap().name, "task-queue");
    let policy = changed.retry_policy.unwrap();
    assert_eq!(policy.maximum_attempts, 5);
    assert_eq!(policy.initial_interval, first.retry_initial_interval);
    let activity = run.pending_activity().await;
    assert_eq!(activity.start_to_close_timeout, seconds(10));
    assert_eq!(activity.retry_maximum_attempts, 5);
    assert!(activity.stamp > first.stamp);
    assert_eq!(run.retry().await.unwrap().stamp, activity.stamp);

    for (options, paths, restore, expected) in [
        (None, &paths[..], false, "ActivityOptions are not provided"),
        (
            None,
            &paths[..],
            true,
            "Both UpdateMask and RestoreOriginal are provided",
        ),
        (
            Some(ActivityOptions::default()),
            &["priority.priority_key"],
            false,
            "Priority is not provided",
        ),
        (
            Some(ActivityOptions::default()),
            &["start_to_close_timeout"],
            false,
            "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId=a ActivityType=activity",
        ),
    ] {
        let result = run.change_options(options, paths, restore).await;
        let error = result.unwrap_err();
        assert_eq!(message(&error, Code::InvalidArgument), expected);
    }

    let restored = run.change_options(None, &[], true).await.unwrap();
    assert_eq!(restored.retry_policy.unwrap().maximum_attempts, 2);
    let activity = run.pending_activity().await;
    let timeout = from_proto_duration(activity.start_to_close_timeout.as_ref());
    assert_eq!(timeout, Duration::MINUTE);
    assert_eq!(activity.retry_maximum_attempts, 2);

    // A reset can restore them as well.
    run.change_options(Some(options), &paths, false)
        .await
        .unwrap();
    run.reset_activity(false, true).await.unwrap();
    assert_eq!(run.pending_activity().await.retry_maximum_attempts, 2);
}

#[tokio::test(start_paused = true)]
async fn a_paused_workflow_gets_no_tasks() {
    let run = Run::with_activity().await;
    let error = run.unpause().await.unwrap_err();
    let text = message(&error, Code::FailedPrecondition);
    assert_eq!(text, "workflow is not paused.");
    let error = run.pause(&"r".repeat(1001)).await.unwrap_err();
    let text = message(&error, Code::InvalidArgument);
    assert_eq!(text, "request id is too long.");

    let transfer = run.host.store.tasks(Category::TRANSFER).pop().unwrap();
    let length = run.history().await.len();
    run.pause("p").await.unwrap();
    run.pause("p").await.unwrap();
    let describe = async || {
        let request = api::DescribeWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            request: Some(frontend::DescribeWorkflowExecutionRequest {
                execution: Some(run.execution.clone()),
                ..Default::default()
            }),
        };
        Box::pin(run.api.describe_workflow_execution(request))
            .await
            .unwrap()
            .workflow_extended_info
            .unwrap()
    };
    let paused = describe().await.pause_info.unwrap();
    assert_eq!(paused.reason, "test");
    assert!(paused.paused_time.is_some());
    let error = run.pause("q").await.unwrap_err();
    let text = message(&error, Code::FailedPrecondition);
    assert_eq!(text, "workflow is already paused.");
    let dispatch = Box::pin(run.api.prepare_activity_transfer(&transfer)).await;
    assert!(dispatch.unwrap().is_none());

    run.unpause().await.unwrap();
    assert!(describe().await.pause_info.is_none());
    assert_eq!(
        types(&run.history().await)[length..],
        [
            EventType::WorkflowExecutionPaused,
            EventType::WorkflowExecutionUnpaused,
            EventType::WorkflowTaskScheduled,
        ]
    );
    let transfers = run.host.store.tasks(Category::TRANSFER);
    let is_activity = |task: &&Task| matches!(task.kind, TaskKind::Activity { .. });
    let last = transfers.iter().rfind(is_activity).unwrap();
    let dispatch = Box::pin(run.api.prepare_activity_transfer(last)).await;
    assert!(dispatch.unwrap().is_some());
}
