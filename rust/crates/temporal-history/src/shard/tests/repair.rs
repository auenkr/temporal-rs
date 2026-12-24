//! History from its end, new options, generated tasks and the checks of standby clusters.

use temporal_proto::temporal::api::common::v1::{Priority, WorkflowExecution};
use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionOptions;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::adminservice::v1 as admin;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use tonic::Code;

use super::workflow_tasks::{Run, activity, message};
use super::*;
use crate::error::Error;

impl Run {
    async fn reverse(
        &self,
        size: i32,
        run_id: &str,
        token: &[u8],
    ) -> Result<(Vec<i64>, Vec<u8>), Error> {
        let request = api::GetWorkflowExecutionHistoryReverseRequest {
            namespace_id: LOCAL_NS.into(),
            request: Some(frontend::GetWorkflowExecutionHistoryReverseRequest {
                execution: Some(WorkflowExecution {
                    run_id: run_id.into(),
                    ..self.execution.clone()
                }),
                maximum_page_size: size,
                next_page_token: token.to_vec().into(),
                ..Default::default()
            }),
        };
        let page = Box::pin(self.api.get_workflow_execution_history_reverse(request)).await?;
        let page = page.response.unwrap();
        let events = page.history.unwrap().events;
        let ids = events.iter().map(|event| event.event_id).collect();
        Ok((ids, page.next_page_token.to_vec()))
    }

    async fn change_priority(
        &self,
        key: i32,
    ) -> Result<api::UpdateWorkflowExecutionOptionsResponse, Error> {
        let request = api::UpdateWorkflowExecutionOptionsRequest {
            namespace_id: LOCAL_NS.into(),
            update_request: Some(frontend::UpdateWorkflowExecutionOptionsRequest {
                workflow_execution: Some(self.execution.clone()),
                workflow_execution_options: Some(WorkflowExecutionOptions {
                    priority: Some(Priority {
                        priority_key: key,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["priority.priority_key".into()],
                }),
                ..Default::default()
            }),
        };
        Box::pin(self.api.update_workflow_execution_options(request)).await
    }
}

#[tokio::test(start_paused = true)]
async fn history_from_its_end() {
    let mut run = Run::start(None).await;
    let (_, token) = run.poll().await;
    run.commands(&token, vec![activity(None)]).await.unwrap();
    let last = run.history().await.last().unwrap().event_id;
    let (all, token) = run.reverse(100, "", &[]).await.unwrap();
    assert_eq!(all, (1..=last).rev().collect::<Vec<_>>());
    assert!(token.is_empty());

    let (mut events, mut token) = run.reverse(1, "", &[]).await.unwrap();
    let other = uuid::Uuid::new_v4().to_string();
    let error = run.reverse(1, &other, &token).await.unwrap_err();
    message(&error, Code::InvalidArgument);
    while !token.is_empty() {
        let page = run.reverse(1, "", &token).await.unwrap();
        events.extend(page.0);
        token = page.1;
    }
    assert_eq!(events, all);
    let error = run.reverse(1, "", b"\xff").await.unwrap_err();
    assert_eq!(
        message(&error, Code::InvalidArgument),
        "Invalid NextPageToken."
    );
}

#[tokio::test(start_paused = true)]
async fn a_change_of_options_adds_one_event() {
    let run = Run::start(None).await;
    let before = run.history().await.len();
    let changed = run.change_priority(2).await.unwrap();
    assert!(changed.update_time.is_some());
    let options = changed.workflow_execution_options.unwrap();
    assert_eq!(options.priority.unwrap().priority_key, 2);
    assert_eq!(run.history().await.len(), before + 1);
    let same = run.change_priority(2).await.unwrap();
    assert!(same.update_time.is_none());
    assert_eq!(run.history().await.len(), before + 1);
}

#[tokio::test(start_paused = true)]
async fn tasks_are_generated_again() {
    let mut run = Run::start(None).await;
    let old = run.host.store.tasks(Category::TRANSFER).len();
    let request = api::RefreshWorkflowTasksRequest {
        namespace_id: LOCAL_NS.into(),
        request: Some(admin::RefreshWorkflowTasksRequest {
            execution: Some(run.execution.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut stale = request.clone();
    stale.request.as_mut().unwrap().min_namespace_config_version = i64::MAX;
    let error = Box::pin(run.api.refresh_workflow_tasks(stale))
        .await
        .unwrap_err();
    assert!(message(&error, Code::Unavailable).contains("below the required"));
    assert_eq!(run.host.store.tasks(Category::TRANSFER).len(), old);
    let events = run.history().await.len();
    Box::pin(run.api.refresh_workflow_tasks(request))
        .await
        .unwrap();
    assert!(run.host.store.tasks(Category::TRANSFER).len() > old);
    assert_eq!(run.history().await.len(), events);
    // The new transfer task is valid.
    run.poll().await;
}

#[tokio::test(start_paused = true)]
async fn standby_checks() {
    let run = Run::start(None).await;
    let first = |execution: WorkflowExecution| api::VerifyFirstWorkflowTaskScheduledRequest {
        namespace_id: LOCAL_NS.into(),
        workflow_execution: Some(execution),
        ..Default::default()
    };
    let request = first(run.execution.clone());
    Box::pin(run.api.verify_first_workflow_task_scheduled(request))
        .await
        .unwrap();
    let request = first(WorkflowExecution {
        workflow_id: "other".into(),
        ..Default::default()
    });
    let error = Box::pin(run.api.verify_first_workflow_task_scheduled(request))
        .await
        .unwrap_err();
    assert!(crate::workflow::event_loader::is_not_found(&error));

    let child = |initiated| api::VerifyChildExecutionCompletionRecordedRequest {
        namespace_id: LOCAL_NS.into(),
        parent_execution: Some(run.execution.clone()),
        child_execution: Some(WorkflowExecution::default()),
        parent_initiated_id: initiated,
        ..Default::default()
    };
    // The event exists and no such child is pending.
    let verified = run.api.verify_child_execution_completion_recorded(child(1));
    Box::pin(verified).await.unwrap();
    let verified = run
        .api
        .verify_child_execution_completion_recorded(child(100));
    let error = Box::pin(verified).await.unwrap_err();
    assert_eq!(
        message(&error, Code::FailedPrecondition),
        "Workflow state is not ready to handle the request."
    );
}
