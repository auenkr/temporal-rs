//! The cases of `namespace_validator_test.go`, and waiting for the end of a handover.

use temporal_common::go;
use temporal_namespace::NamespaceRecord;
use temporal_proto::temporal::{
    api::{
        operatorservice::v1::{
            DeleteNamespaceRequest, DescribeNamespaceRestoreRequest, RestoreNamespaceRequest,
            SoftDeleteNamespaceRequest,
        },
        workflowservice::v1::{
            GetClusterInfoRequest, RespondNexusTaskCompletedRequest, RespondNexusTaskFailedRequest,
            RespondWorkflowTaskCompletedRequest, StartWorkflowExecutionRequest,
        },
    },
    server::api::token::v1::NexusTask,
};

use super::*;
use crate::chain::testing::*;

const ID: &str = "test-namespace-id";
const RANDOM: &str = "/temporal.api.workflowservice.v1.WorkflowService/Random";

fn namespaces(records: impl Into<Vec<NamespaceRecord>>, enforce: bool) -> Namespaces {
    let config = config(&[
        (
            keys::ENABLE_TOKEN_NAMESPACE_ENFORCEMENT.key(),
            enforce.into(),
        ),
        (keys::MAX_ID_LENGTH_LIMIT.key(), 14.into()),
        (
            keys::NAMESPACE_CACHE_REFRESH_INTERVAL.key(),
            go::Duration::from_secs(10).into(),
        ),
    ]);
    Namespaces::new(Store::new(records).registry(), &config)
}

fn in_state(state: NamespaceState) -> NamespaceRecord {
    with_state(
        namespace(NAMESPACE, CURRENT),
        state,
        ReplicationState::Normal,
    )
}

fn in_handover() -> NamespaceRecord {
    with_state(
        namespace(NAMESPACE, CURRENT),
        NamespaceState::Registered,
        ReplicationState::Handover,
    )
}

fn token(namespace_id: &str) -> prost::bytes::Bytes {
    let token = Task {
        namespace_id: namespace_id.into(),
        workflow_id: "wid".into(),
        ..Default::default()
    };
    token.encode_to_vec().into()
}

fn completed(name: &str, task_token: prost::bytes::Bytes) -> RespondWorkflowTaskCompletedRequest {
    RespondWorkflowTaskCompletedRequest {
        namespace: name.into(),
        task_token,
        ..Default::default()
    }
}

fn start(name: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: name.into(),
        ..Default::default()
    }
}

fn is_invalid_argument(result: &Result<(), ServiceError>) -> bool {
    matches!(result, Err(e) if matches!(e.kind(), ErrorKind::InvalidArgument))
}

fn is_not_found(result: &Result<(), ServiceError>) -> bool {
    matches!(result, Err(e) if matches!(e.kind(), ErrorKind::NamespaceNotFound { .. }))
}

fn is_invalid_state(result: &Result<(), ServiceError>) -> bool {
    matches!(result, Err(e) if matches!(e.kind(), ErrorKind::NamespaceInvalidState { .. }))
}

#[tokio::test]
async fn needs_a_namespace() {
    let namespaces = namespaces([namespace(NAMESPACE, CURRENT)], false);
    let requests: [&dyn ApiRequest; 4] = [
        &start(""),
        // The name does not replace the one in the token.
        &completed(NAMESPACE, prost::bytes::Bytes::new()),
        &completed(NAMESPACE, token("")),
        &completed(NAMESPACE, b"\xff".as_slice().into()),
    ];
    for request in requests {
        assert!(is_invalid_argument(
            &namespaces.check(RANDOM, request).await
        ));
    }
}

#[tokio::test]
async fn reports_missing_namespaces() {
    let namespaces = namespaces([namespace(NAMESPACE, CURRENT)], false);
    let result = namespaces.check(RANDOM, &start("missing")).await;
    assert!(is_not_found(&result));
    let request = completed(NAMESPACE, token("missing-id"));
    assert!(is_not_found(&namespaces.check(RANDOM, &request).await));
}

/// `Test_StateValidationIntercept_StatusFromNamespace`: the states in which calls are allowed.
#[tokio::test]
async fn checks_the_state() {
    use NamespaceState::{Deleted, Deprecated, Registered, SoftDeleted};
    let (workflow, operator, admin, nexus) = (
        api::WORKFLOW_SERVICE,
        api::OPERATOR_SERVICE,
        api::ADMIN_SERVICE,
        api::NEXUS_SERVICE,
    );
    let all = [Registered, Deprecated, Deleted, SoftDeleted].as_slice();
    // The states of Go's table, first the allowed ones, then the others.
    let cases: [(&str, &str, &[NamespaceState], &[NamespaceState]); 15] = [
        (
            workflow,
            "StartWorkflowExecution",
            &[Registered],
            &[Deprecated, Deleted, SoftDeleted],
        ),
        (
            workflow,
            "SignalWithStartWorkflowExecution",
            &[Registered],
            &[Deprecated, Deleted],
        ),
        (
            workflow,
            "ExecuteMultiOperation",
            &[Registered],
            &[Deprecated],
        ),
        (
            workflow,
            "StartActivityExecution",
            &[Registered],
            &[Deprecated],
        ),
        (
            workflow,
            "StartNexusOperationExecution",
            &[Registered],
            &[Deprecated],
        ),
        (
            workflow,
            "PollWorkflowTaskQueue",
            &[Registered, Deprecated],
            &[Deleted],
        ),
        (workflow, "ListWorkflowExecutions", &[], &[SoftDeleted]),
        (
            workflow,
            "UpdateNamespace",
            &[Registered, Deprecated, SoftDeleted],
            &[Deleted],
        ),
        (operator, "DeleteNamespace", all, &[]),
        (
            operator,
            "SoftDeleteNamespace",
            &[Registered, SoftDeleted],
            &[Deprecated, Deleted],
        ),
        (
            operator,
            "RestoreNamespace",
            &[Registered, SoftDeleted],
            &[Deprecated, Deleted],
        ),
        (operator, "DescribeNamespaceRestore", all, &[]),
        (admin, "DescribeMutableState", all, &[]),
        (
            admin,
            "DeleteWorkflowExecution",
            &[Registered, Deprecated, Deleted],
            &[],
        ),
        (
            nexus,
            "DispatchNexusTask",
            &[Registered],
            &[Deprecated, Deleted],
        ),
    ];
    for (service, method, allowed, refused) in cases {
        let method = format!("{service}{method}");
        for &state in allowed {
            let namespaces = namespaces([in_state(state)], false);
            let result = namespaces.check(&method, &start(NAMESPACE)).await;
            assert_eq!(result, Ok(()), "{method} {state:?}");
        }
        for &state in refused {
            let namespaces = namespaces([in_state(state)], false);
            let result = namespaces.check(&method, &start(NAMESPACE)).await;
            assert!(is_invalid_state(&result), "{method} {state:?}");
        }
    }

    let namespaces = namespaces([in_handover()], false);
    let result = namespaces.check(START, &start(NAMESPACE)).await;
    assert_eq!(result, Err(ServiceError::namespace_handover()));
    let update = format!("{workflow}UpdateNamespace");
    let result = namespaces.check(&update, &start(NAMESPACE)).await;
    assert_eq!(result, Ok(()));
}

#[tokio::test]
async fn checks_the_state_of_the_namespace_in_the_token() {
    let method = format!("{}RespondWorkflowTaskCompleted", api::WORKFLOW_SERVICE);
    let request = completed("", token(ID));
    for (state, allowed) in [
        (NamespaceState::Registered, true),
        (NamespaceState::Deprecated, true),
        (NamespaceState::Deleted, false),
    ] {
        let result = namespaces([in_state(state)], false)
            .check(&method, &request)
            .await;
        assert_eq!(result.is_ok(), allowed);
        assert_eq!(is_invalid_state(&result), !allowed);
    }
}

/// APIs that look for the namespace themselves, or do not need one.
#[tokio::test]
async fn leaves_some_namespaces_to_the_handler() {
    use admin::get_namespace_request::Attributes;
    let get = |attributes| admin::GetNamespaceRequest { attributes };
    let describe = |namespace: &str, id: &str| DescribeNamespaceRequest {
        namespace: namespace.into(),
        id: id.into(),
        ..Default::default()
    };
    let register = |namespace: &str| RegisterNamespaceRequest {
        namespace: namespace.into(),
        ..Default::default()
    };
    let host = |namespace: &str| admin::DescribeHistoryHostRequest {
        namespace: namespace.into(),
        ..Default::default()
    };
    let batch = |all_namespaces| admin::StartAdminBatchOperationRequest {
        all_namespaces,
        ..Default::default()
    };
    let cases: [(&dyn ApiRequest, bool); 14] = [
        (&GetClusterInfoRequest::default(), true),
        (&describe("", ID), true),
        (&describe(NAMESPACE, ""), true),
        (&describe("", ""), false),
        (&register("new"), true),
        (&register(""), false),
        (&get(Some(Attributes::Namespace(NAMESPACE.into()))), true),
        (&get(Some(Attributes::Id(ID.into()))), true),
        (&get(Some(Attributes::Id(String::new()))), false),
        (&get(None), false),
        (&host(""), true),
        (&host(NAMESPACE), true),
        (&batch(true), true),
        (&batch(false), false),
    ];
    // There are no namespaces, so none of these may be looked up.
    let namespaces = namespaces(Vec::new(), false);
    for (i, (request, allowed)) in cases.into_iter().enumerate() {
        let result = namespaces.check(RANDOM, request).await;
        assert_eq!(result.is_ok(), allowed, "case {i}");
        assert_eq!(is_invalid_argument(&result), !allowed, "case {i}");
    }
}

#[tokio::test]
async fn some_requests_work_without_namespace() {
    macro_rules! check {
        ($($request:ty),*) => {$({
            let with = |name: &str| {
                let mut request = <$request>::default();
                *request.namespace_mut().unwrap() = name.into();
                request
            };
            let namespaces = namespaces([namespace(NAMESPACE, CURRENT)], false);
            assert_eq!(namespaces.check(RANDOM, &with("")).await, Ok(()));
            assert_eq!(namespaces.check(RANDOM, &with(NAMESPACE)).await, Ok(()));
            assert!(is_not_found(&namespaces.check(RANDOM, &with("missing")).await));
        })*};
    }
    check!(
        admin::AddSearchAttributesRequest,
        admin::RemoveSearchAttributesRequest,
        admin::GetSearchAttributesRequest,
        operator::AddSearchAttributesRequest,
        operator::RemoveSearchAttributesRequest,
        operator::ListSearchAttributesRequest,
        admin::ListExecutionsRequest,
        admin::CountExecutionsRequest
    );
}

#[tokio::test]
async fn compares_the_namespaces_of_token_and_request() {
    let records = || [namespace("a", CURRENT), namespace("b", CURRENT)];
    let nexus_token = NexusTask {
        namespace_id: "a-id".into(),
        task_queue: "task-queue".into(),
        task_id: "test-task-id".into(),
        ..Default::default()
    };
    let nexus_token: prost::bytes::Bytes = nexus_token.encode_to_vec().into();
    let query_token = QueryTask {
        namespace_id: "a-id".into(),
        ..Default::default()
    };
    let query_token: prost::bytes::Bytes = query_token.encode_to_vec().into();
    for (name, enforce, allowed) in [
        ("a", true, true),
        ("a", false, true),
        ("b", true, false),
        ("b", false, true),
        // The token is enough.
        ("", true, true),
        ("missing", true, true),
    ] {
        let namespaces = namespaces(records(), enforce);
        let requests: [&dyn ApiRequest; 4] = [
            &completed(name, token("a-id")),
            &RespondQueryTaskCompletedRequest {
                namespace: name.into(),
                task_token: query_token.clone(),
                ..Default::default()
            },
            &RespondNexusTaskCompletedRequest {
                namespace: name.into(),
                task_token: nexus_token.clone(),
                ..Default::default()
            },
            &RespondNexusTaskFailedRequest {
                namespace: name.into(),
                task_token: nexus_token.clone(),
                ..Default::default()
            },
        ];
        for request in requests {
            let result = namespaces.check(RANDOM, request).await;
            assert_eq!(result.is_ok(), allowed, "{name} {enforce}");
            assert_eq!(is_invalid_argument(&result), !allowed, "{name} {enforce}");
        }
    }
}

/// `Test_NamespaceValidateIntercept` and `TestSetNamespace`
#[tokio::test]
async fn fills_in_the_name() {
    let namespaces = namespaces([namespace(NAMESPACE, CURRENT)], false);
    let mut request = completed("", token(ID));
    assert_eq!(namespaces.fill_in(&mut request).await, Ok(()));
    assert_eq!(request.namespace, NAMESPACE);
    let mut request = completed("given", token(ID));
    assert_eq!(namespaces.fill_in(&mut request).await, Ok(()));
    assert_eq!(request.namespace, "given");

    let mut request = start("");
    assert_eq!(namespaces.fill_in(&mut request).await, Ok(()));
    assert_eq!(request.namespace, "");
    assert_eq!(namespaces.fill_in(&mut start(NAMESPACE)).await, Ok(()));
    let result = namespaces.fill_in(&mut start("test-namespace1")).await;
    assert!(is_invalid_argument(&result));
}

#[tokio::test]
async fn deletes_workflows_of_deleted_namespaces() {
    let method = format!("{}DeleteWorkflowExecution", api::ADMIN_SERVICE);
    let request = admin::DeleteWorkflowExecutionRequest {
        namespace_id: ID.into(),
        ..Default::default()
    };
    let check = async |records: Vec<NamespaceRecord>| {
        namespaces(records, false).check(&method, &request).await
    };
    assert_eq!(
        check(vec![in_state(NamespaceState::Registered)]).await,
        Ok(())
    );
    assert_eq!(check(vec![]).await, Ok(()));
    let handover = Err(ServiceError::namespace_handover());
    assert_eq!(check(vec![in_handover()]).await, handover);

    let store = Store::new(Vec::new());
    let error = ServiceError::unavailable("down");
    *lock(&store.error) = Some(error.clone());
    let namespaces = Namespaces::new(store.registry(), &config(&[]));
    assert_eq!(namespaces.check(&method, &request).await, Err(error));

    let by_name = admin::DeleteWorkflowExecutionRequest {
        namespace: "missing".into(),
        ..Default::default()
    };
    let namespaces = self::namespaces(Vec::new(), false);
    assert!(is_not_found(&namespaces.check(&method, &by_name).await));
    let empty = admin::DeleteWorkflowExecutionRequest::default();
    assert!(is_invalid_argument(
        &namespaces.check(&method, &empty).await
    ));
}

#[tokio::test]
#[allow(clippy::field_reassign_with_default)]
async fn takes_name_or_id_to_delete_and_restore() {
    macro_rules! check {
        ($($method:literal $request:ident),*) => {$({
            let method = format!("{}{}", api::OPERATOR_SERVICE, $method);
            let request = |namespace: &str, namespace_id: &str| {
                let mut request = $request::default();
                request.namespace = namespace.into();
                request.namespace_id = namespace_id.into();
                request
            };
            let namespaces = namespaces([in_state(NamespaceState::SoftDeleted)], false);
            assert_eq!(namespaces.check(&method, &request("", ID)).await, Ok(()));
            assert_eq!(namespaces.check(&method, &request(NAMESPACE, "")).await, Ok(()));
            assert!(is_not_found(&namespaces.check(&method, &request("", "missing")).await));
            assert_eq!(
                namespaces.check(&method, &request("", "")).await,
                Err(namespace_not_set())
            );
            assert_eq!(
                namespaces.check(&method, &request(NAMESPACE, ID)).await,
                Err(ServiceError::invalid_argument(
                    "Only one of namespace name or Id should be set on request."
                ))
            );
        })*};
    }
    check!(
        "DeleteNamespace" DeleteNamespaceRequest,
        "SoftDeleteNamespace" SoftDeleteNamespaceRequest,
        "RestoreNamespace" RestoreNamespaceRequest,
        "DescribeNamespaceRestore" DescribeNamespaceRestoreRequest
    );
}

#[tokio::test]
async fn names_the_namespace() {
    let namespaces = namespaces([namespace(NAMESPACE, CURRENT)], false);
    let name = async |request: &dyn ApiRequest| namespaces.name(RANDOM, request).await;
    assert_eq!(name(&start(NAMESPACE)).await.unwrap(), NAMESPACE);
    assert!(name(&start("missing")).await.is_err());
    let register = RegisterNamespaceRequest {
        namespace: "new".into(),
        ..Default::default()
    };
    assert_eq!(name(&register).await.unwrap(), "new");
    let error = name(&GetClusterInfoRequest::default()).await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::Internal);
}

#[tokio::test(start_paused = true)]
async fn waits_for_the_end_of_a_handover() {
    let store = Store::new([in_handover()]);
    let interval = go::Duration::from_secs(10);
    let config = config(&[(
        keys::NAMESPACE_CACHE_REFRESH_INTERVAL.key(),
        interval.into(),
    )]);
    let namespaces = Namespaces::new(store.registry(), &config);
    namespaces.registry.start().await.unwrap();

    // Not in time: with and without deadline.
    let handover = Err(ServiceError::namespace_handover());
    let (waited, result) = namespaces.wait_for_handover(START, NAMESPACE, None).await;
    assert_eq!(result, handover);
    assert!(waited.unwrap() >= interval.to_std());
    let deadline = Utc::now() + chrono::TimeDelta::seconds(5);
    let (waited, result) = namespaces
        .wait_for_handover(START, NAMESPACE, Some(deadline))
        .await;
    assert_eq!(result, handover);
    let waited = waited.unwrap();
    assert!(waited > Duration::from_secs(4) && waited < Duration::from_secs(5));

    // These do not wait.
    let update = format!("{}UpdateNamespace", api::WORKFLOW_SERVICE);
    let admin = format!("{}DescribeMutableState", api::ADMIN_SERVICE);
    for (method, name) in [
        (update.as_str(), NAMESPACE),
        (&admin, NAMESPACE),
        (START, ""),
    ] {
        let result = namespaces.wait_for_handover(method, name, None).await;
        assert_eq!(result, (None, Ok(())));
    }

    // It ends after a while.
    let end = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let mut record = namespace(NAMESPACE, OTHER);
        record.notification_version = 2;
        *lock(&store.records) = vec![record];
    };
    let ((waited, result), ()) =
        tokio::join!(namespaces.wait_for_handover(START, NAMESPACE, None), end);
    assert_eq!(result, Ok(()));
    let waited = waited.unwrap();
    assert!(waited >= Duration::from_secs(3) && waited < interval.to_std());
    let result = namespaces.wait_for_handover(START, NAMESPACE, None).await;
    assert_eq!(result, (None, Ok(())));
}
