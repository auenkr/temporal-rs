use temporal_proto::temporal::api::{
    enums::v1::{DescribeTaskQueueMode, TaskQueueKind, TaskQueueType},
    taskqueue::v1::{
        BuildIdAssignmentRule, CompatibleBuildIdRedirectRule, RateLimit, TaskQueueVersionSelection,
    },
};

use super::{update_task_queue_config_request::RateLimitUpdate, *};

const NAMESPACE_ID: &str = "test-namespace-id";

#[allow(deprecated)]
#[tokio::test]
async fn describe_preserves_unknown_wire_values() {
    let (handler, matching) = handler_and_matching(&[]);
    let mut request = describe("/_sys/queue/1", DescribeTaskQueueMode::Unspecified);
    request.api_mode = 99;
    assert_invalid(
        handler.describe_task_queue(Request::new(request)).await,
        "task queue name cannot start with reserved prefix /_sys/",
    );
    assert!(lock(&matching.requests).describe_queue.is_empty());

    for (mode, expected) in [(0, 99), (99, 99), (1, TaskQueueType::Workflow as i32)] {
        let mut request = describe("queue", DescribeTaskQueueMode::Unspecified);
        request.api_mode = mode;
        request.task_queue_type = 99;
        handler
            .describe_task_queue(Request::new(request))
            .await
            .unwrap();
        let sent = lock(&matching.requests).describe_queue.pop().unwrap();
        let desc = sent.desc_request.unwrap();
        assert_eq!(desc.api_mode, mode);
        assert_eq!(desc.task_queue_type, expected);
    }
}

fn queue(name: &str, kind: TaskQueueKind) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.into(),
        kind: kind.into(),
        ..Default::default()
    })
}

#[allow(deprecated)]
fn describe(name: &str, mode: DescribeTaskQueueMode) -> DescribeTaskQueueRequest {
    DescribeTaskQueueRequest {
        namespace: NAMESPACE.into(),
        task_queue: queue(name, TaskQueueKind::Normal),
        api_mode: mode.into(),
        ..Default::default()
    }
}

#[allow(deprecated)]
#[tokio::test]
async fn describes_task_queues() {
    use DescribeTaskQueueMode::{Enhanced, Unspecified};

    let (handler, matching) = handler_and_matching(&[]);
    let both = [TaskQueueType::Workflow, TaskQueueType::Activity].map(i32::from);
    for (name, mode, kind, expected) in [
        (
            "queue",
            Unspecified,
            TaskQueueType::Unspecified,
            TaskQueueType::Workflow,
        ),
        (
            "queue",
            Unspecified,
            TaskQueueType::Activity,
            TaskQueueType::Activity,
        ),
        (
            "/_sys/queue/1",
            Unspecified,
            TaskQueueType::Nexus,
            TaskQueueType::Nexus,
        ),
        (
            "queue",
            Enhanced,
            TaskQueueType::Activity,
            TaskQueueType::Workflow,
        ),
    ] {
        let mut request = describe(name, mode);
        request.set_task_queue_type(kind);
        let result = handler.describe_task_queue(Request::new(request.clone()));
        assert!(result.await.unwrap().into_inner().fairness_enabled);
        request.set_task_queue_type(expected);
        request.task_queue_types = both.into();
        let sent = lock(&matching.requests).describe_queue.pop().unwrap();
        assert_eq!(sent.namespace_id, NAMESPACE_ID);
        assert_eq!(sent.desc_request, Some(request));
    }
}

#[allow(deprecated)]
#[tokio::test]
async fn rejects_invalid_descriptions() {
    let limit = (
        keys::REACHABILITY_QUERY_BUILD_ID_LIMIT.key(),
        Value::from(1),
    );
    let (handler, matching) = handler_and_matching(&[limit]);
    let send = |request| handler.describe_task_queue(Request::new(request));
    let enhanced = DescribeTaskQueueMode::Enhanced;

    let mut request = describe("queue", DescribeTaskQueueMode::Unspecified);
    request.report_task_reachability = true;
    request.versions = Some(TaskQueueVersionSelection {
        build_ids: vec!["1".into(), "2".into()],
        ..Default::default()
    });
    let message = "Too many build ids queried at once with ReportTaskReachability==true, limit: 1";
    assert_invalid(send(request).await, message);

    let mut request = describe("queue", enhanced);
    let sticky = request.task_queue.as_mut().unwrap();
    sticky.set_kind(TaskQueueKind::Sticky);
    sticky.normal_name = "normal".into();
    let message = "Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.";
    assert_invalid(send(request).await, message);

    let result = send(describe("/_sys/queue/1", enhanced)).await;
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert!(lock(&matching.requests).describe_queue.is_empty());
}

#[tokio::test]
async fn lists_partitions() {
    let (handler, matching) = handler_and_matching(&[]);
    let request = |name: &str| {
        Request::new(ListTaskQueuePartitionsRequest {
            namespace: NAMESPACE.into(),
            task_queue: queue(name, TaskQueueKind::Normal),
        })
    };
    let result = handler.list_task_queue_partitions(request("queue"));
    let partitions = result.await.unwrap().into_inner();
    assert_eq!(partitions.activity_task_queue_partitions.len(), 1);
    assert_eq!(partitions.workflow_task_queue_partitions.len(), 2);
    let result = handler.list_task_queue_partitions(request("/_sys/queue/1"));
    result.await.unwrap_err();
    let expected = matching::ListTaskQueuePartitionsRequest {
        namespace: NAMESPACE.into(),
        namespace_id: NAMESPACE_ID.into(),
        task_queue: queue("queue", TaskQueueKind::Normal),
    };
    assert_eq!(lock(&matching.requests).list_partitions, [expected]);
}

fn limit(requests_per_second: f32, reason: usize) -> Option<RateLimitUpdate> {
    Some(RateLimitUpdate {
        rate_limit: Some(RateLimit {
            requests_per_second,
        }),
        reason: "r".repeat(reason),
    })
}

#[tokio::test]
async fn configures_task_queues() {
    let limits = [
        (
            keys::MATCHING_MAX_FAIRNESS_KEY_WEIGHT_OVERRIDES.key(),
            Value::from(2),
        ),
        (keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(20)),
    ];
    let (handler, matching) = handler_and_matching(&limits);
    let send = |kind: TaskQueueType, change: &dyn Fn(&mut UpdateTaskQueueConfigRequest)| {
        let mut request = UpdateTaskQueueConfigRequest {
            namespace: NAMESPACE.into(),
            task_queue: "test-task-queue".into(),
            task_queue_type: kind.into(),
            ..Default::default()
        };
        change(&mut request);
        handler.update_task_queue_config(Request::new(request))
    };
    let (workflow, activity) = (TaskQueueType::Workflow, TaskQueueType::Activity);
    let result = send(workflow, &|r| r.update_queue_rate_limit = limit(0.0, 0));
    let message = "Setting rate limit on workflow task queues is not allowed.";
    assert_invalid(result.await, message);
    let result = send(workflow, &|r| {
        r.update_fairness_key_rate_limit_default = limit(0.0, 0);
    });
    let message = "Setting fairness key rate limit on workflow task queues is not allowed.";
    assert_invalid(result.await, message);

    let result = send(activity, &|r| r.update_queue_rate_limit = limit(-1.0, 0));
    let message = "RequestsPerSecond for UpdateQueueRateLimit rate limit must be non-negative.";
    assert_invalid(result.await, message);
    let result = send(activity, &|r| {
        r.update_fairness_key_rate_limit_default = limit(1.0, 1001);
    });
    let message = "UpdateFairnessKeyRateLimitDefault.Reason field too long (max 1000 characters).";
    assert_invalid(result.await, message);
    let result = send(activity, &|r| r.identity = "i".repeat(21));
    assert_invalid(result.await, "Identity field too long (max 20 characters).");

    let weights = |set: &[(&str, f32)], unset: &[&str]| {
        let set = set.iter().map(|(key, weight)| ((*key).to_owned(), *weight));
        let set: std::collections::BTreeMap<_, _> = set.collect();
        let unset: Vec<_> = unset.iter().map(|key| (*key).to_owned()).collect();
        send(workflow, &|r| {
            r.set_fairness_weight_overrides = set.clone();
            r.unset_fairness_weight_overrides = unset.clone();
        })
    };
    let long = "k".repeat(65);
    for (set, unset, message) in [
        (
            &[("a", 1.0), ("b", 1.0)][..],
            &["c"][..],
            "too many fairness weight overrides in request: got 3, maximum 2",
        ),
        (
            &[("", 1.0)],
            &[],
            "fairness weight override key must not be empty",
        ),
        (&[], &[""], "fairness weight override key must not be empty"),
        (
            &[(long.as_str(), 1.0)],
            &[],
            "fairness key length exceeds limit",
        ),
        (&[], &[long.as_str()], "fairness key length exceeds limit"),
        (
            &[("a", 0.0)],
            &[],
            "invalid fairness weight weight for key \"a\": must be greater than zero",
        ),
        (
            &[("a", 1.0)],
            &["a"],
            "fairness weight override key \"a\" present in both set and unset lists",
        ),
    ] {
        assert_invalid(weights(set, unset).await, message);
    }
    assert!(lock(&matching.requests).config.is_empty());
    let result = weights(&[("key1", 1.5), ("key2", 2.0)], &[]).await;
    assert!(result.unwrap().into_inner().config.is_some());
    assert_eq!(
        lock(&matching.requests).config[0].namespace_id,
        NAMESPACE_ID
    );
    let result = send(activity, &|r| r.update_queue_rate_limit = limit(1.0, 1000));
    result.await.unwrap();
}

#[tokio::test]
async fn updates_sets_of_build_ids() {
    use update_worker_build_id_compatibility_request::{
        AddNewCompatibleVersion, MergeSets, Operation,
    };

    let request = |operation| UpdateWorkerBuildIdCompatibilityRequest {
        namespace: NAMESPACE.into(),
        task_queue: "queue".into(),
        operation,
    };
    let add = |new: &str, existing: &str| {
        Some(Operation::AddNewCompatibleBuildId(
            AddNewCompatibleVersion {
                new_build_id: new.into(),
                existing_compatible_build_id: existing.into(),
                make_set_default: false,
            },
        ))
    };
    let (service, _) = handler_and_matching(&[]);
    let result = service.update_worker_build_id_compatibility(Request::new(request(None)));
    let error = ServiceError::from(result.await.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    let message =
        "Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.";
    assert_eq!(error.message(), message);
    let result = service.get_worker_build_id_compatibility(Request::new(Default::default()));
    assert_eq!(result.await.unwrap_err().message(), message);

    let settings = [
        (
            keys::FRONTEND_ENABLE_WORKER_VERSIONING_DATA_AP_IS.key(),
            Value::from(true),
        ),
        (keys::WORKER_BUILD_ID_SIZE_LIMIT.key(), Value::from(5)),
    ];
    let (service, matching) = handler_and_matching(&settings);
    let send = |request| service.update_worker_build_id_compatibility(Request::new(request));
    let empty = String::new;
    let too_long = " Worker build IDs to be no larger than 5 characters";
    for (operation, problems) in [
        (None, "an operation to be specified".to_owned()),
        (
            add("", ""),
            "`add_new_compatible_version` to be set, `existing_compatible_version` to be set"
                .into(),
        ),
        (
            add("123456", ""),
            format!("{too_long}, `existing_compatible_version` to be set"),
        ),
        (
            Some(Operation::AddNewBuildIdInNewDefaultSet(empty())),
            "`add_new_version_id_in_new_default_set` to be set".into(),
        ),
        (
            Some(Operation::PromoteSetByBuildId(empty())),
            "`promote_set_by_version_id` to be set".into(),
        ),
        (
            Some(Operation::PromoteBuildIdWithinSet(empty())),
            "`promote_version_id_within_set` to be set".into(),
        ),
        (
            Some(Operation::PromoteSetByBuildId("123456".into())),
            too_long.into(),
        ),
    ] {
        let expected =
            format!("request to update worker build ID compatability requires: , {problems}");
        assert_invalid(send(request(operation)).await, &expected);
    }
    // Only the length of the new ID is limited.
    for operation in [
        add("1", "1234567"),
        Some(Operation::MergeSets(MergeSets::default())),
    ] {
        let request = request(operation);
        send(request.clone()).await.unwrap();
        let sent = lock(&matching.requests).update_sets.pop().unwrap();
        assert_eq!(
            (&*sent.namespace_id, &*sent.task_queue),
            (NAMESPACE_ID, "queue")
        );
        let Some(
            matching::update_worker_build_id_compatibility_request::Operation::ApplyPublicRequest(
                apply,
            ),
        ) = sent.operation
        else {
            panic!("{:?}", sent.operation)
        };
        assert_eq!(apply.request, Some(request));
    }
    let get = GetWorkerBuildIdCompatibilityRequest {
        namespace: NAMESPACE.into(),
        task_queue: "queue".into(),
        ..Default::default()
    };
    let result = service.get_worker_build_id_compatibility(Request::new(get.clone()));
    assert_eq!(
        result.await.unwrap().into_inner().major_version_sets.len(),
        1
    );
    assert_eq!(lock(&matching.requests).get_sets[0].request, Some(get));
}

#[tokio::test]
async fn updates_versioning_rules() {
    use update_worker_versioning_rules_request::{
        AddCompatibleBuildIdRedirectRule, CommitBuildId, DeleteBuildIdAssignmentRule,
        InsertBuildIdAssignmentRule, Operation, ReplaceBuildIdAssignmentRule,
        ReplaceCompatibleBuildIdRedirectRule,
    };

    let request = |operation| UpdateWorkerVersioningRulesRequest {
        namespace: NAMESPACE.into(),
        task_queue: "queue".into(),
        operation: Some(operation),
        ..Default::default()
    };
    let (service, _) = handler_and_matching(&[]);
    let message = "Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace.";
    let result = service.update_worker_versioning_rules(Request::new(Default::default()));
    assert_eq!(result.await.unwrap_err().message(), message);
    let result = service.get_worker_versioning_rules(Request::new(Default::default()));
    assert_eq!(result.await.unwrap_err().message(), message);

    let enabled = keys::FRONTEND_ENABLE_WORKER_VERSIONING_RULE_AP_IS.key();
    let (service, matching) = handler_and_matching(&[(enabled, Value::from(true))]);
    let send = |request| service.update_worker_versioning_rules(Request::new(request));
    let assignment = |length| {
        Some(BuildIdAssignmentRule {
            target_build_id: "b".repeat(length),
            ..Default::default()
        })
    };
    let redirect = |source, target| {
        Some(CompatibleBuildIdRedirectRule {
            source_build_id: "b".repeat(source),
            target_build_id: "b".repeat(target),
        })
    };
    let insert = |length| {
        Operation::InsertAssignmentRule(InsertBuildIdAssignmentRule {
            rule: assignment(length),
            ..Default::default()
        })
    };
    let add = |source, target| {
        Operation::AddCompatibleRedirectRule(AddCompatibleBuildIdRedirectRule {
            rule: redirect(source, target),
        })
    };
    for (operation, length) in [
        (insert(256), 256),
        (
            Operation::ReplaceAssignmentRule(ReplaceBuildIdAssignmentRule {
                rule: assignment(256),
                ..Default::default()
            }),
            256,
        ),
        // The target is checked first.
        (add(257, 256), 256),
        (add(257, 255), 257),
        (
            Operation::ReplaceCompatibleRedirectRule(ReplaceCompatibleBuildIdRedirectRule {
                rule: redirect(1, 256),
            }),
            256,
        ),
        (
            Operation::CommitBuildId(CommitBuildId {
                target_build_id: "b".repeat(256),
                force: false,
            }),
            256,
        ),
    ] {
        let expected = format!("BuildId must be <= 255 characters, was {length}");
        assert_invalid(send(request(operation)).await, &expected);
    }
    let delete = Operation::DeleteAssignmentRule(DeleteBuildIdAssignmentRule::default());
    for operation in [insert(255), delete] {
        let request = request(operation);
        let response = send(request.clone()).await.unwrap().into_inner();
        assert_eq!(response.conflict_token, "token");
        let sent = lock(&matching.requests).update_rules.pop().unwrap();
        assert_eq!(
            (&*sent.namespace_id, &*sent.task_queue),
            (NAMESPACE_ID, "queue")
        );
        let expected = matching::update_worker_versioning_rules_request::Command::Request(request);
        assert_eq!(sent.command, Some(expected));
    }
    let get = GetWorkerVersioningRulesRequest {
        namespace: NAMESPACE.into(),
        task_queue: "queue".into(),
    };
    let result = service.get_worker_versioning_rules(Request::new(get.clone()));
    assert_eq!(result.await.unwrap().into_inner().conflict_token, "token");
    let expected = matching::get_worker_versioning_rules_request::Command::Request(get);
    assert_eq!(
        lock(&matching.requests).get_rules[0].command,
        Some(expected)
    );
}
