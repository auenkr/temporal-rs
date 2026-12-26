use temporal_common::metrics::Capture;
use temporal_dynamicconfig::{ConstrainedValue, Constraints, StaticClient, Values};
use temporal_proto::temporal::api::{
    common::v1::WorkerVersionCapabilities,
    deployment::v1::WorkerDeploymentOptions,
    enums::v1::{
        NamespaceState, ReplicationState, TaskQueueKind, TaskQueueType, WorkerVersioningMode,
    },
    session::v1::{
        MultiSessionOptions, SingleSessionOptions, WorkerSessionOptions,
        worker_session_options::Admission,
    },
    worker::v1::WorkerHeartbeat,
};

use super::*;
use crate::{chain::RequestInfo, workflow_handler::versioning::Poller};

const MINUTE: Duration = Duration::from_secs(60);

struct Setup {
    store: Arc<testing::Store>,
    registry: Arc<Registry>,
    matching: Arc<Matching>,
    handler: Arc<WorkflowHandler>,
}

impl Setup {
    fn new(records: Vec<NamespaceRecord>, config: &Arc<Collection>, matching: Matching) -> Self {
        let store = testing::Store::new(records);
        let registry = store.registry();
        let matching = Arc::new(matching);
        let handler = new_handler(config, registry.clone(), Arc::default(), matching.clone());
        Self {
            store,
            registry,
            matching,
            handler,
        }
    }

    fn simple(matching: Matching) -> Self {
        let record = testing::namespace(NAMESPACE, CURRENT);
        Self::new(vec![record], &testing::config(&[]), matching)
    }

    fn service(&self) -> Arc<dyn WorkflowService> {
        self.handler.clone()
    }

    /// Waits until `count` of the requests to matching is not 0.
    async fn wait_for(&self, count: fn(&MatchingRequests) -> usize) {
        let wait = async {
            while count(&lock(&self.matching.requests)) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(MINUTE, wait).await.unwrap();
    }
}

fn info(timeout: Option<Duration>, metrics: Handler) -> RequestInfo {
    RequestInfo {
        method: "method",
        namespace: NAMESPACE.into(),
        routing_key: Default::default(),
        deadline: timeout.map(|timeout| Utc::now() + timeout),
        metrics,
        claims: None,
    }
}

fn within<T>(timeout: Duration, message: T) -> Request<T> {
    let mut request = Request::new(message);
    let info = info(Some(timeout), Handler::noop());
    request.extensions_mut().insert(info);
    request
}

fn queue(name: &str, kind: TaskQueueKind) -> Option<TaskQueue> {
    let sticky = kind == TaskQueueKind::Sticky;
    Some(TaskQueue {
        name: name.into(),
        kind: kind.into(),
        normal_name: if sticky { "normal-queue" } else { "" }.into(),
    })
}

fn activity_poll() -> PollActivityTaskQueueRequest {
    PollActivityTaskQueueRequest {
        namespace: NAMESPACE.into(),
        task_queue: queue("queue", TaskQueueKind::Normal),
        ..Default::default()
    }
}

fn workflow_poll() -> PollWorkflowTaskQueueRequest {
    PollWorkflowTaskQueueRequest {
        namespace: NAMESPACE.into(),
        task_queue: queue("queue", TaskQueueKind::Normal),
        ..Default::default()
    }
}

fn nexus_poll() -> PollNexusTaskQueueRequest {
    PollNexusTaskQueueRequest {
        namespace: NAMESPACE.into(),
        task_queue: queue("queue", TaskQueueKind::Normal),
        ..Default::default()
    }
}

#[test]
fn validates_versions_of_polls() {
    let capabilities = |use_versioning, series: &str| WorkerVersionCapabilities {
        build_id: "build-id".into(),
        use_versioning,
        deployment_series_name: series.into(),
    };
    let versioned = WorkerDeploymentOptions {
        deployment_name: "deployment".into(),
        build_id: "build-id".into(),
        worker_versioning_mode: WorkerVersioningMode::Versioned.into(),
    };
    let old = Some("v0.1_or_v0.2");
    let series = Some("v0.3");
    for (i, (capabilities, deployment, block, deprecated)) in [
        (capabilities(false, ""), None, false, None),
        (capabilities(true, ""), None, false, old),
        (capabilities(true, "series"), None, false, series),
        (capabilities(true, "series"), Some(versioned), true, None),
        (capabilities(true, ""), None, true, old),
        (capabilities(true, "series"), None, true, series),
    ]
    .into_iter()
    .enumerate()
    {
        let settings = [(
            keys::FRONTEND_BLOCK_OLD_VERSIONING_POLLERS.key(),
            Value::from(block),
        )];
        let setup = Setup::new(vec![], &testing::config(&settings), Matching::default());
        let capture = Arc::new(Capture::default());
        let mut request = Request::new(());
        request
            .extensions_mut()
            .insert(info(None, capture.handler()));
        let (context, ()) = Context::split(request);
        let poller = Poller {
            namespace: NAMESPACE,
            task_queue: None,
            capabilities: Some(&capabilities),
            deployment: deployment.as_ref(),
        };
        let result = setup.handler.validate_poll_versioning(&context, poller);
        if block && deprecated.is_some() {
            let error = result.unwrap_err();
            assert!(
                matches!(error.kind(), ErrorKind::PermissionDenied { .. }),
                "case {i}: {error:?}"
            );
        } else {
            assert!(result.is_ok(), "case {i}: {result:?}");
        }
        let recordings = capture.named("deprecated_worker_versioning_poll");
        let Some(version) = deprecated else {
            assert!(recordings.is_empty(), "case {i}");
            continue;
        };
        assert_eq!(recordings.len(), 1, "case {i}");
        assert_eq!(recordings[0].tags["worker_versioning_version"], version);
        let action = if block { "blocked" } else { "allowed" };
        assert_eq!(recordings[0].tags["action_type"], action);
    }
}

#[tokio::test]
async fn requires_time_to_poll() {
    let setup = Setup::simple(Matching::default());
    let service = setup.service();
    let missing = "Context timeout is not set.";
    let result = service.poll_workflow_task_queue(Request::new(workflow_poll()));
    assert_invalid(result.await, missing);
    let result = service.poll_activity_task_queue(Request::new(activity_poll()));
    assert_invalid(result.await, missing);
    let result = service.poll_nexus_task_queue(Request::new(nexus_poll()));
    assert_invalid(result.await, missing);

    let short = Duration::from_millis(1999);
    let errors = [
        service
            .poll_workflow_task_queue(within(short, workflow_poll()))
            .await
            .unwrap_err(),
        service
            .poll_activity_task_queue(within(short, activity_poll()))
            .await
            .unwrap_err(),
        service
            .poll_nexus_task_queue(within(short, nexus_poll()))
            .await
            .unwrap_err(),
    ];
    for error in errors {
        let error = ServiceError::from(error);
        assert!(matches!(error.kind(), ErrorKind::FailedPrecondition));
        assert_eq!(error.message(), "Context timeout is too short.");
    }
    assert!(lock(&setup.matching.requests).metadata.is_empty());
}

#[tokio::test]
async fn forwards_polls() {
    let setup = Setup::simple(Matching::default());
    let service = setup.service();
    let response = service.poll_workflow_task_queue(within(MINUTE, workflow_poll()));
    assert_eq!(response.await.unwrap().into_inner().attempt, 5);
    let response = service.poll_activity_task_queue(within(MINUTE, activity_poll()));
    assert_eq!(response.await.unwrap().into_inner().attempt, 5);
    let response = service.poll_nexus_task_queue(within(MINUTE, nexus_poll()));
    let response = response.await.unwrap().into_inner();
    assert_eq!(response, PollNexusTaskQueueResponse::default());

    tokio::task::yield_now().await;
    let requests = lock(&setup.matching.requests);
    let id = format!("{NAMESPACE}-id");
    let workflow = &requests.poll_workflow[0];
    assert_eq!(workflow.namespace_id, id);
    assert_eq!(workflow.poll_request, Some(workflow_poll()));
    assert!(!workflow.poller_id.is_empty());
    let activity = &requests.poll_activity[0];
    assert_eq!(activity.namespace_id, id);
    assert_eq!(activity.poll_request, Some(activity_poll()));
    assert_ne!(activity.poller_id, workflow.poller_id);
    assert_eq!(requests.poll_nexus[0].request, Some(nexus_poll()));
    assert!(requests.cancel_poll.is_empty());
    assert!(requests.heartbeat.is_empty());
}

#[tokio::test]
async fn records_heartbeats_of_nexus_polls() {
    let setup = Setup::simple(Matching::default());
    let request = PollNexusTaskQueueRequest {
        worker_heartbeat: vec![WorkerHeartbeat::default()],
        identity: "worker".into(),
        ..nexus_poll()
    };
    let service = setup.service();
    let result = service.poll_nexus_task_queue(within(MINUTE, request));
    result.await.unwrap();
    setup.wait_for(|requests| requests.heartbeat.len()).await;
    let requests = lock(&setup.matching.requests);
    let poll = requests.poll_nexus[0].request.as_ref().unwrap();
    assert!(poll.worker_heartbeat.is_empty());
    let heartbeat = requests.heartbeat[0].heartbeart_request.as_ref().unwrap();
    assert_eq!(heartbeat.namespace, NAMESPACE);
    assert_eq!(heartbeat.identity, "worker");
    assert_eq!(heartbeat.worker_heartbeat.len(), 1);
}

#[tokio::test]
async fn cancels_abandoned_polls() {
    let setup = Setup::simple(Matching {
        no_tasks: true,
        ..Default::default()
    });
    let service = setup.service();
    let poll = service.poll_activity_task_queue(within(MINUTE, activity_poll()));
    // Drops the poll, as tonic does when the client goes away.
    tokio::select! {
        result = poll => panic!("{result:?}"),
        () = setup.wait_for(|requests| requests.poll_activity.len()) => {}
    }
    // Nothing is left to do for the poll once its tasks end.
    setup.handler.poll_tasks().close();
    setup.handler.poll_tasks().wait().await;
    let requests = lock(&setup.matching.requests);
    let cancel = &requests.cancel_poll[0];
    assert_eq!(cancel.namespace_id, format!("{NAMESPACE}-id"));
    assert_eq!(cancel.poller_id, requests.poll_activity[0].poller_id);
    assert_eq!(cancel.task_queue, activity_poll().task_queue);
    assert_eq!(cancel.task_queue_type(), TaskQueueType::Activity);
}

/// Whether polls end if the namespace changes, and that those of another namespace go on.
#[tokio::test]
async fn ends_polls_of_namespaces_that_go_away() {
    use NamespaceState::{Registered, SoftDeleted};

    let local = |state| {
        let record = testing::namespace(NAMESPACE, CURRENT);
        let mut record = testing::with_state(record, state, ReplicationState::Unspecified);
        record.is_global = false;
        record
    };
    let global = |state, cluster| {
        let record = testing::namespace(NAMESPACE, cluster);
        testing::with_state(record, state, ReplicationState::Unspecified)
    };
    for (i, (before, mut after, ends)) in [
        (local(Registered), local(SoftDeleted), true),
        (
            global(Registered, CURRENT),
            global(SoftDeleted, CURRENT),
            true,
        ),
        (local(Registered), local(Registered), false),
        (global(Registered, CURRENT), global(Registered, OTHER), true),
    ]
    .into_iter()
    .enumerate()
    {
        let other = testing::namespace("other", CURRENT);
        let matching = Matching {
            no_tasks: true,
            ..Default::default()
        };
        let records = vec![before, other.clone()];
        let setup = Setup::new(records, &testing::config(&[]), matching);
        setup.registry.start().await.unwrap();
        let service = setup.service();
        let mut poll = service.poll_workflow_task_queue(within(MINUTE, workflow_poll()));
        let elsewhere = PollWorkflowTaskQueueRequest {
            namespace: "other".into(),
            ..workflow_poll()
        };
        let mut other_poll = service.poll_workflow_task_queue(within(MINUTE, elsewhere));
        let both_wait = async {
            while lock(&setup.matching.requests).poll_workflow.len() < 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            result = &mut poll => panic!("case {i}: {result:?}"),
            result = &mut other_poll => panic!("case {i}: {result:?}"),
            () = both_wait => {}
        }

        after.notification_version = 2;
        *lock(&setup.store.records) = vec![after, other];
        setup.registry.start().await.unwrap();
        let short = Duration::from_millis(20);
        match tokio::time::timeout(short, &mut poll).await {
            Ok(response) => {
                assert!(ends, "case {i}");
                let response = response.unwrap().into_inner();
                assert_eq!(response, PollWorkflowTaskQueueResponse::default());
            }
            Err(_) => assert!(!ends, "case {i}"),
        }
        let result = tokio::time::timeout(short, &mut other_poll).await;
        assert!(result.is_err(), "case {i}");
        setup.registry.stop();
    }
}

#[tokio::test]
async fn polls_with_sessions() {
    const ENABLED: &str = "enabled-namespace";
    const DISABLED: &str = "disabled-namespace";
    const NAME: &str = "sticky-worker";
    let values = [
        &keys::ENABLE_SINGLE_SESSION_WORKERS,
        &keys::ENABLE_MULTI_SESSION_WORKERS,
    ]
    .map(|setting| {
        let constraints = Constraints {
            namespace: ENABLED.into(),
            ..Default::default()
        };
        let value = ConstrainedValue::new(constraints, Value::from(true));
        let values = Values::from(vec![value]);
        (setting.key().to_owned(), Arc::new(values))
    });
    let config = Collection::new(Arc::new(StaticClient::new(values.into_iter().collect())));
    let single = Some(WorkerSessionOptions {
        admission: Some(Admission::SingleSession(SingleSessionOptions {
            stable_identity: NAME.into(),
        })),
    });
    let multi = Some(WorkerSessionOptions {
        admission: Some(Admission::MultiSession(MultiSessionOptions::default())),
    });
    let sticky = TaskQueueKind::Sticky;
    let no_multi = "Multi-session workers are disabled for this namespace.";
    let no_single = "Single-session workers are disabled for this namespace.";
    for (namespace, kind, options, disabled) in [
        (DISABLED, TaskQueueKind::Normal, None, None),
        (DISABLED, sticky, None, None),
        (DISABLED, sticky, multi.clone(), Some(no_multi)),
        (ENABLED, sticky, multi, None),
        (DISABLED, sticky, single.clone(), Some(no_single)),
        (ENABLED, sticky, single, None),
    ] {
        let records = [ENABLED, DISABLED].map(|name| testing::namespace(name, CURRENT));
        let setup = Setup::new(records.into(), &config, Matching::default());
        let service = setup.service();
        let workflow = PollWorkflowTaskQueueRequest {
            namespace: namespace.into(),
            task_queue: queue(NAME, kind),
            session_options: options.clone(),
            worker_instance_key: NAME.into(),
            ..Default::default()
        };
        let activity = PollActivityTaskQueueRequest {
            namespace: namespace.into(),
            task_queue: queue(NAME, kind),
            session_options: options,
            worker_instance_key: NAME.into(),
            ..Default::default()
        };
        let result = service.poll_workflow_task_queue(within(MINUTE, workflow.clone()));
        let workflow_error = result.await.err();
        let result = service.poll_activity_task_queue(within(MINUTE, activity.clone()));
        let activity_error = result.await.err();
        let requests = lock(&setup.matching.requests);
        let Some(message) = disabled else {
            assert!(workflow_error.is_none(), "{workflow_error:?}");
            assert!(activity_error.is_none(), "{activity_error:?}");
            assert_eq!(requests.poll_workflow[0].poll_request, Some(workflow));
            assert_eq!(requests.poll_activity[0].poll_request, Some(activity));
            continue;
        };
        for error in [workflow_error, activity_error] {
            let error = ServiceError::from(error.unwrap());
            assert!(matches!(error.kind(), ErrorKind::FailedPrecondition));
            assert_eq!(error.message(), message);
        }
        assert!(requests.metadata.is_empty());
    }
}

#[tokio::test]
async fn matching_canceled_with_live_caller() {
    let message = "UpdateTaskQueue: lockTaskQueue: context canceled";
    let setup = Setup::simple(Matching::default());
    lock(&setup.matching.errors).push(("poll_workflow_task_queue", Status::cancelled(message)));
    let service = setup.service();
    let poll = service.poll_workflow_task_queue(within(Duration::from_secs(65), workflow_poll()));
    let status = tokio::time::timeout(Duration::from_secs(5), poll)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Cancelled);
    assert_eq!(status.message(), message);
    tokio::task::yield_now().await;
    let requests = lock(&setup.matching.requests);
    assert_eq!(requests.poll_workflow.len(), 1);
    assert!(requests.cancel_poll.is_empty());
}
