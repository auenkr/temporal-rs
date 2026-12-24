use temporal_proto::temporal::api::{
    common::v1::WorkflowType,
    enums::v1::WorkflowExecutionStatus,
    workflow::v1::WorkflowExecutionInfo,
    workflowservice::v1::{DescribeWorkflowExecutionRequest, SignalWorkflowExecutionRequest},
};

use super::*;
use migrate_schedule_request::SchedulerTarget;

fn request(target: SchedulerTarget) -> MigrateScheduleRequest {
    MigrateScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: "test-schedule".into(),
        target: target.into(),
        identity: "test-identity".into(),
        request_id: "test-request-id".into(),
    }
}

fn schedule_workflow() -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: "temporal-sys-scheduler:test-schedule".into(),
        run_id: String::new(),
    })
}

/// The requests to the workflow and to CHASM.
fn assert_migrated(peers: &Peers, migrated: bool) {
    let mut requests = std::mem::take(&mut *lock(&peers.requests)).into_iter();
    let describe = requests.next().unwrap();
    assert_eq!(
        *describe
            .downcast::<history::DescribeWorkflowExecutionRequest>()
            .unwrap(),
        history::DescribeWorkflowExecutionRequest {
            namespace_id: NAMESPACE_ID.into(),
            request: Some(DescribeWorkflowExecutionRequest {
                namespace: NAMESPACE.into(),
                execution: schedule_workflow(),
            }),
        }
    );
    let migrate = requests.next();
    assert_eq!(migrate.is_some(), migrated);
    if let Some(migrate) = migrate {
        assert_eq!(
            *migrate
                .downcast::<scheduler::MigrateToWorkflowRequest>()
                .unwrap(),
            scheduler::MigrateToWorkflowRequest {
                namespace_id: NAMESPACE_ID.into(),
                schedule_id: "test-schedule".into(),
                identity: "test-identity".into(),
                request_id: "test-request-id".into(),
            }
        );
    }
}

/// `TestMigrateScheduleToWorkflow*`
#[tokio::test]
async fn migrates_to_workflows() {
    type Described = history::DescribeWorkflowExecutionResponse;
    const DESCRIBE: &str = "describe_workflow_execution";

    let (handler, peers) = handler();
    let migrate = || handler.migrate_schedule(Request::new(request(SchedulerTarget::Workflow)));
    let not_found = |message: &str| Status::from(ServiceError::not_found(message));
    let missing = || {
        let error = Err(not_found("workflow not found"));
        peers.answers.push::<Described>(DESCRIBE, error);
    };
    missing();
    migrate().await.unwrap();
    assert_migrated(&peers, true);

    let info = |name: &str, status: WorkflowExecutionStatus| {
        Ok(Described {
            workflow_execution_info: Some(WorkflowExecutionInfo {
                r#type: Some(WorkflowType { name: name.into() }),
                status: status.into(),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let sentinel = "temporal-sys-dummy-workflow";
    let running = WorkflowExecutionStatus::Running;
    let completed = WorkflowExecutionStatus::Completed;
    for (name, status) in [
        ("temporal-sys-scheduler-workflow", running),
        (sentinel, completed),
    ] {
        peers.answers.push(DESCRIBE, info(name, status));
        migrate().await.unwrap();
        assert_migrated(&peers, true);
    }
    peers.answers.push(DESCRIBE, info(sentinel, running));
    assert_error(
        migrate().await,
        &ErrorKind::Unavailable,
        "schedule is a sentinel; please retry after sentinel expires",
    );
    assert_migrated(&peers, false);

    missing();
    let error = Err(not_found("schedule not found"));
    let answers = &peers.answers;
    answers.push::<scheduler::MigrateToWorkflowResponse>("migrate_to_workflow", error);
    assert_error(
        migrate().await,
        &ErrorKind::NotFound(Default::default()),
        "schedule not found",
    );
    assert_migrated(&peers, true);
    let error = Err(Status::unavailable("no host"));
    peers.answers.push::<Described>(DESCRIBE, error);
    assert_error(migrate().await, &ErrorKind::Unavailable, "no host");
    assert_migrated(&peers, false);
}

#[tokio::test]
async fn migrates_to_chasm() {
    let (handler, peers) = handler();
    let migrate = |request| handler.migrate_schedule(Request::new(request));
    let request = request(SchedulerTarget::Chasm);
    migrate(request.clone()).await.unwrap();
    let sent: history::SignalWorkflowExecutionRequest = peers.sent();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    let expected = SignalWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: schedule_workflow(),
        signal_name: "migrate-to-chasm".into(),
        identity: "test-identity".into(),
        request_id: "test-request-id".into(),
        ..Default::default()
    };
    assert_eq!(sent.signal_request, Some(expected));

    type Change = fn(&mut MigrateScheduleRequest);
    let cases: [(Change, &str); 5] = [
        (|r| r.namespace.clear(), "Namespace is not set on request."),
        (
            |r| r.schedule_id.clear(),
            "ScheduleId is not set on request.",
        ),
        (|r| r.target = 0, "Target is not set on request."),
        (|r| r.identity.clear(), "Identity is not set on request."),
        (|r| r.target = 7, "unknown migration target: 7"),
    ];
    for (change, message) in cases {
        let mut request = request.clone();
        change(&mut request);
        assert_invalid(migrate(request).await, message);
    }
    assert!(peers.is_unused());
}
