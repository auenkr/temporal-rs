use std::time::SystemTime;

use temporal_persistence::PersistenceError;
use temporal_proto::temporal::{
    api::{
        enums::v1::TaskReachability::{
            self, ClosedWorkflows, ExistingWorkflows, NewWorkflows, OpenWorkflows, Unspecified,
        },
        taskqueue::v1::TaskQueueReachability,
    },
    server::api::{
        clock::v1::HybridLogicalClock,
        persistence::v1::{
            BuildId, CompatibleVersionSet, TaskQueueUserData, VersionedTaskQueueUserData,
            VersioningData, build_id::State,
        },
    },
};

use super::{
    visibility::{Visibility, handler_of},
    *,
};

/// Three sets of versions. The first was the default long ago, the second until just now.
pub(super) fn user_data() -> matching::GetTaskQueueUserDataResponse {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.unwrap().as_millis() as i64;
    let set = |wall_clock, ids: &[(&str, State)]| CompatibleVersionSet {
        build_ids: ids
            .iter()
            .map(|(id, state)| BuildId {
                id: (*id).into(),
                state: (*state).into(),
                ..Default::default()
            })
            .collect(),
        became_default_timestamp: Some(HybridLogicalClock {
            wall_clock,
            ..Default::default()
        }),
        ..Default::default()
    };
    let version_sets = vec![
        set(
            1,
            &[
                ("gone", State::Deleted),
                ("old1", State::Active),
                ("old2", State::Active),
            ],
        ),
        set(now, &[("recent", State::Active)]),
        set(now, &[("new", State::Active), ("it's", State::Active)]),
    ];
    let data = TaskQueueUserData {
        versioning_data: Some(VersioningData {
            version_sets,
            ..Default::default()
        }),
        ..Default::default()
    };
    matching::GetTaskQueueUserDataResponse {
        user_data: Some(VersionedTaskQueueUserData {
            data: Some(data),
            version: 1,
        }),
        ..Default::default()
    }
}

fn enabled() -> (&'static str, Value) {
    let key = keys::FRONTEND_ENABLE_WORKER_VERSIONING_DATA_AP_IS.key();
    (key, Value::from(true))
}

fn request(build_id: &str, reachability: TaskReachability) -> GetWorkerTaskReachabilityRequest {
    GetWorkerTaskReachabilityRequest {
        namespace: NAMESPACE.into(),
        build_ids: vec![build_id.into()],
        task_queues: vec!["it's a queue".into()],
        reachability: reachability.into(),
    }
}

#[tokio::test]
async fn asks_for_workflows_of_compatible_versions() {
    let old = "BuildIds IN ('versioned:old1','versioned:old2')";
    let new = r"BuildIds IN ('versioned:new','versioned:it\'s')";
    let new_or_none = format!("(BuildIds IS NULL OR {new})");
    let running = r#" AND ExecutionStatus = "Running""#;
    let closed = r#" AND ExecutionStatus != "Running""#;
    let cases: &[(&str, TaskReachability, &[TaskReachability], Option<String>)] = &[
        ("unknown", Unspecified, &[], None),
        ("gone", Unspecified, &[], None),
        ("old1", Unspecified, &[], None),
        ("old2", Unspecified, &[ExistingWorkflows], Some(old.into())),
        ("old2", NewWorkflows, &[], None),
        (
            "recent",
            OpenWorkflows,
            &[NewWorkflows, OpenWorkflows],
            Some(format!("BuildIds IN ('versioned:recent'){running}")),
        ),
        ("new", ExistingWorkflows, &[], None),
        (
            "it's",
            ExistingWorkflows,
            &[NewWorkflows, ExistingWorkflows],
            Some(new_or_none.clone()),
        ),
        (
            "it's",
            OpenWorkflows,
            &[NewWorkflows, OpenWorkflows],
            Some(format!("{new_or_none}{running}")),
        ),
        (
            "it's",
            ClosedWorkflows,
            &[NewWorkflows, ClosedWorkflows],
            Some(format!("{new}{closed}")),
        ),
        ("it's", NewWorkflows, &[NewWorkflows], None),
        (
            "",
            ExistingWorkflows,
            &[ExistingWorkflows],
            Some(r#"BuildIds = "unversioned""#.into()),
        ),
    ];
    for (build_id, kind, expected, query) in cases {
        let matching = Arc::new(Matching::default());
        let (handler, visibility) = handler_of(Visibility::default(), matching, &[enabled()]);
        let response = handler.get_worker_task_reachability(Request::new(request(build_id, *kind)));
        let response = response.await.unwrap().into_inner();
        let result = &response.build_id_reachability[0];
        assert_eq!(result.build_id, *build_id);
        let expected = TaskQueueReachability {
            task_queue: "it's a queue".into(),
            reachability: expected.iter().map(|r| (*r).into()).collect(),
        };
        assert_eq!(result.task_queue_reachability, [expected], "{build_id}");
        let counts = lock(&visibility.counts);
        let sent: Vec<_> = counts.iter().map(|c| c.query.clone()).collect();
        let query = query.as_ref();
        let query = query.map(|q| format!(r"TaskQueue = 'it\'s a queue' AND {q}"));
        assert_eq!(sent, Vec::from_iter(query), "{build_id}");
    }
}

#[tokio::test]
async fn finds_task_queues_and_fetches_each_once() {
    let settings = [
        enabled(),
        (
            keys::REACHABILITY_TASK_QUEUE_SCAN_LIMIT.key(),
            Value::from(1),
        ),
    ];
    let matching = Arc::new(Matching::default());
    let (handler, _) = handler_of(Visibility::default(), matching.clone(), &settings);
    let response =
        handler.get_worker_task_reachability(Request::new(GetWorkerTaskReachabilityRequest {
            build_ids: vec!["old2".into(), "recent".into()],
            task_queues: Vec::new(),
            ..request("", Unspecified)
        }));
    let response = response.await.unwrap().into_inner();
    let ids = response.build_id_reachability.iter();
    let ids: Vec<_> = ids.map(|r| r.build_id.as_str()).collect();
    assert_eq!(ids, ["old2", "recent"]);
    for result in &response.build_id_reachability {
        let queues = &result.task_queue_reachability;
        assert_eq!(queues.len(), 2);
        assert_eq!(queues[0].task_queue, "first");
        assert!(queues[0].reachability.contains(&ExistingWorkflows.into()));
        let skipped = TaskQueueReachability {
            task_queue: "second".into(),
            reachability: vec![Unspecified.into()],
        };
        assert_eq!(queues[1], skipped);
    }
    let requests = lock(&matching.requests);
    assert_eq!(requests.mapping.len(), 2);
    assert_eq!(requests.mapping[0].namespace_id, "test-namespace-id");
    assert_eq!(requests.user_data.len(), 1);
    assert_eq!(requests.user_data[0].task_queue, "first");
    assert_eq!(requests.user_data[0].task_queue_type, 1);
}

#[tokio::test]
async fn rejects_invalid_questions() {
    let (disabled, _) = handler_of(Visibility::default(), Arc::default(), &[]);
    let result = disabled.get_worker_task_reachability(Request::new(request("a", Unspecified)));
    let error = ServiceError::from(result.await.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    assert_eq!(
        error.message(),
        "Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace."
    );

    let settings = [
        enabled(),
        (
            keys::REACHABILITY_QUERY_BUILD_ID_LIMIT.key(),
            Value::from(2),
        ),
        (keys::WORKER_BUILD_ID_SIZE_LIMIT.key(), Value::from(3)),
    ];
    let (handler, visibility) = handler_of(Visibility::default(), Arc::default(), &settings);
    let ask = |build_ids: &[&str], task_queues: &[&str], reachability| {
        handler.get_worker_task_reachability(Request::new(GetWorkerTaskReachabilityRequest {
            namespace: NAMESPACE.into(),
            build_ids: build_ids.iter().map(|id| (*id).into()).collect(),
            task_queues: task_queues.iter().map(|q| (*q).into()).collect(),
            reachability,
        }))
    };
    let message = "Must query at least one build ID (or empty string for unversioned worker)";
    assert_invalid(ask(&[], &[], 0).await, message);
    let message = "Too many build ids queried at once, limit: 2";
    assert_invalid(ask(&["a", "b", "c"], &[], 0).await, message);
    let message = "Build ID exceeds configured limit.workerBuildIdSize, use a shorter build ID.";
    assert_invalid(ask(&["long"], &[], 0).await, message);
    let message = "Cannot get reachability of an unversioned worker without specifying at least one task queue (empty build ID is interpereted as unversioned)";
    assert_invalid(ask(&["a", ""], &[], 0).await, message);
    let result = ask(&["new"], &["/_sys/queue/x"], 0).await;
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    let message = "Unsupported reachability type: 99";
    assert_invalid(ask(&[""], &["queue"], 99).await, message);
    assert!(lock(&visibility.counts).is_empty());
}

#[tokio::test]
async fn hides_errors() {
    let failing = Visibility {
        error: Some(PersistenceError::Unavailable("secret".into())),
        ..Default::default()
    };
    let (handler, _) = handler_of(failing, Arc::default(), &[enabled()]);
    let ask = |handler: &Arc<dyn WorkflowService>| {
        let handler = handler.clone();
        let request = Request::new(request("", Unspecified));
        async move { handler.get_worker_task_reachability(request).await }
    };
    assert_error(ask(&handler).await, &ErrorKind::Internal, "Internal error");

    let failing = Matching {
        errors: Mutex::new(vec![(
            "get_task_queue_user_data",
            Status::unavailable("secret"),
        )]),
        ..Default::default()
    };
    let (handler, _) = handler_of(Visibility::default(), Arc::new(failing), &[enabled()]);
    assert_error(ask(&handler).await, &ErrorKind::Internal, "Internal error");
}
