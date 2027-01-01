use std::{any::Any, collections::BTreeMap, sync::Mutex};

use temporal_common::error::ErrorKind;
use temporal_dynamicconfig::Value;
use temporal_persistence::types::ClusterMember as Member;
use temporal_proto::temporal::{
    api::{
        common::v1::{DataBlob, WorkflowExecution},
        enums::v1::TaskQueueType,
        workflowservice::v1 as workflow,
    },
    server::api::{
        history::v1::TaskRange,
        persistence::v1::{
            NamespaceDetail, NamespaceInfo as StoredInfo,
            NamespaceReplicationConfig as StoredReplication, StorageUsage, TaskQueueTypeUserData,
            TaskQueueUserData, VersionedTaskQueueUserData,
        },
    },
    server::chasm::lib::scheduler::proto::v1 as scheduler,
};

use super::{admin_service_server::AdminService, *};
use crate::{
    chain::testing::{self, CURRENT, NAMESPACE, lock},
    workflow_handler::tests::{
        Answers,
        visibility::{self, Visibility},
    },
};

const NAMESPACE_ID: &str = "test-namespace-id";
const RUN_ID: &str = "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b";

/// All dependencies of the handler. They keep the requests they get.
#[derive(Default)]
struct Peers {
    requests: Mutex<Vec<Box<dyn Any + Send>>>,
    answers: Answers,
}

impl Peers {
    fn keep<T: Send + 'static>(&self, request: T) {
        lock(&self.requests).push(Box::new(request));
    }

    /// The only request since the last call.
    #[track_caller]
    fn sent<T: 'static>(&self) -> T {
        let mut requests = std::mem::take(&mut *lock(&self.requests));
        assert_eq!(requests.len(), 1);
        *requests.remove(0).downcast().expect("another request")
    }

    fn is_unused(&self) -> bool {
        lock(&self.requests).is_empty()
    }
}

const STORAGE_USAGE: StorageUsage = StorageUsage {
    mutable_state_byte_seconds: 7,
    history_byte_seconds: 8,
};

macro_rules! peers {
    ($service:ident, $module:ident;
     $($name:ident: $request:ident => $response:ident { $($value:tt)* };)*) => {
        #[tonic::async_trait]
        impl $service for Peers {
            $(async fn $name(
                &self,
                request: Request<$module::$request>,
            ) -> Result<Response<$module::$response>, Status> {
                self.keep(request.into_inner());
                let answer = self.answers.take(stringify!($name));
                answer
                    .unwrap_or(Ok($module::$response { $($value)* }))
                    .map(Response::new)
            })*
        }
    };
}

peers! {
    HistoryService, history;
    describe_mutable_state: DescribeMutableStateRequest => DescribeMutableStateResponse {
        current_storage_usage: Some(STORAGE_USAGE),
        ..Default::default()
    };
    force_delete_workflow_execution: ForceDeleteWorkflowExecutionRequest
        => ForceDeleteWorkflowExecutionResponse {
            response: Some(DeleteWorkflowExecutionResponse {
                warnings: vec!["warning".into()],
            }),
        };
    refresh_workflow_tasks: RefreshWorkflowTasksRequest => RefreshWorkflowTasksResponse {};
    get_workflow_execution_raw_history_v2: GetWorkflowExecutionRawHistoryV2Request
        => GetWorkflowExecutionRawHistoryV2Response {
            response: Some(GetWorkflowExecutionRawHistoryV2Response {
                next_page_token: "next".into(),
                ..Default::default()
            }),
        };
    list_tasks: ListTasksRequest => ListTasksResponse {
        response: Some(ListHistoryTasksResponse {
            next_page_token: "next".into(),
            ..Default::default()
        }),
    };
    describe_history_host: DescribeHistoryHostRequest => DescribeHistoryHostResponse {
        address: "host".into(),
        ..Default::default()
    };
    add_tasks: AddTasksRequest => AddTasksResponse {};
    list_queues: ListQueuesRequest => ListQueuesResponse {
        queues: vec![history::list_queues_response::QueueInfo {
            queue_name: "queue".into(),
            message_count: 2,
            last_message_id: 1,
        }],
        next_page_token: "next".into(),
    };
    reapply_events: ReapplyEventsRequest => ReapplyEventsResponse {};
    describe_workflow_execution: DescribeWorkflowExecutionRequest
        => DescribeWorkflowExecutionResponse { ..Default::default() };
    signal_workflow_execution: SignalWorkflowExecutionRequest
        => SignalWorkflowExecutionResponse { ..Default::default() };
    start_workflow_execution: StartWorkflowExecutionRequest
        => StartWorkflowExecutionResponse { ..Default::default() };
}

peers! {
    SchedulerService, scheduler;
    migrate_to_workflow: MigrateToWorkflowRequest => MigrateToWorkflowResponse {};
}

fn user_data() -> TaskQueueTypeUserData {
    TaskQueueTypeUserData {
        config: Some(Default::default()),
        ..Default::default()
    }
}

peers! {
    MatchingService, matching;
    describe_task_queue_partition: DescribeTaskQueuePartitionRequest
        => DescribeTaskQueuePartitionResponse {
            versions_info_internal: BTreeMap::from([("version".into(), Default::default())]),
            ..Default::default()
        };
    force_unload_task_queue_partition: ForceUnloadTaskQueuePartitionRequest
        => ForceUnloadTaskQueuePartitionResponse { was_loaded: true };
    get_task_queue_user_data: GetTaskQueueUserDataRequest => GetTaskQueueUserDataResponse {
        user_data: Some(VersionedTaskQueueUserData {
            data: Some(TaskQueueUserData {
                per_type: BTreeMap::from([(TaskQueueType::Activity.into(), user_data())]),
                ..Default::default()
            }),
            version: 3,
        }),
        ..Default::default()
    };
}

peers! {
    OperatorService, operator;
    list_search_attributes: ListSearchAttributesRequest => ListSearchAttributesResponse {
        storage_schema: BTreeMap::from([("Text01".into(), "TEXT".into())]),
        ..Default::default()
    };
}

peers! {
    WorkflowService, workflow;
    start_workflow_execution: StartWorkflowExecutionRequest => StartWorkflowExecutionResponse {
        run_id: "started".into(),
        ..Default::default()
    };
    describe_workflow_execution: DescribeWorkflowExecutionRequest
        => DescribeWorkflowExecutionResponse { ..Default::default() };
    query_workflow: QueryWorkflowRequest => QueryWorkflowResponse { ..Default::default() };
    terminate_workflow_execution: TerminateWorkflowExecutionRequest
        => TerminateWorkflowExecutionResponse {};
}

impl Hosts for Peers {
    fn membership(&self) -> Result<MembershipInfo, ServiceError> {
        Ok(MembershipInfo {
            reachable_members: vec!["host".into()],
            ..Default::default()
        })
    }

    fn history(&self, shard: i32) -> Result<String, ServiceError> {
        Ok(format!("owner of {shard}"))
    }
}

fn cluster(name: &str) -> ClusterMetadata {
    ClusterMetadata {
        cluster_name: name.into(),
        history_shard_count: 4,
        ..Default::default()
    }
}

#[async_trait]
impl Database for Peers {
    fn remote_clusters(&self) -> &super::remote::RemoteClusters {
        panic!("unexpected remote cluster upsert")
    }

    async fn delete_cluster(&self, name: &str) -> Result<(), ServiceError> {
        panic!("unexpected cluster deletion: {name}")
    }

    async fn namespace(&self, key: &NamespaceKey) -> Result<metadata::Namespace, ServiceError> {
        self.keep((key.name.clone(), key.id.clone()));
        let detail = NamespaceDetail {
            info: Some(StoredInfo {
                id: "id".into(),
                owner: "owner".into(),
                ..Default::default()
            }),
            replication_config: Some(StoredReplication {
                clusters: vec!["a".into(), "b".into()],
                ..Default::default()
            }),
            config_version: 5,
            ..Default::default()
        };
        Ok(metadata::Namespace {
            detail: detail.into(),
            is_global: true,
            notification_version: 1,
        })
    }

    async fn cluster(&self, name: &str) -> Result<ClusterMetadata, ServiceError> {
        Ok(cluster(name))
    }

    async fn clusters(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<(Vec<ClusterMetadata>, Vec<u8>), ServiceError> {
        self.keep((page_size, page_token));
        Ok((vec![cluster("a")], "next".into()))
    }

    async fn cluster_members(
        &self,
        request: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, ServiceError> {
        self.keep(request.clone());
        let member = Member {
            role: ServiceType::History,
            host_id: uuid::Uuid::parse_str(RUN_ID).unwrap().into(),
            rpc_address: Some([127, 0, 0, 1].into()),
            rpc_port: 7234,
            session_start: time::zero(),
            last_heartbeat: time::zero(),
            record_expiry: time::zero(),
        };
        Ok(GetClusterMembersResponse {
            active_members: vec![member],
            next_page_token: "next".into(),
        })
    }

    async fn tasks(
        &self,
        fair: bool,
        request: &GetTasksRequest,
    ) -> Result<task::GetTasksResponse, ServiceError> {
        self.keep((fair, request.clone()));
        Ok(task::GetTasksResponse {
            next_page_token: "next".into(),
            ..Default::default()
        })
    }
}

fn handler_with(settings: &[(&str, Value)]) -> (Arc<dyn AdminService>, Arc<Peers>) {
    handler_of(settings, Arc::default())
}

fn handler_of(
    settings: &[(&str, Value)],
    visibility: Arc<Visibility>,
) -> (Arc<dyn AdminService>, Arc<Peers>) {
    let peers = Arc::new(Peers::default());
    let store = testing::Store::new(vec![
        testing::namespace(NAMESPACE, CURRENT),
        testing::namespace("passive", testing::OTHER),
    ]);
    let parts = Parts {
        registry: store.registry(),
        current_cluster: CURRENT.into(),
        shard_count: 4,
        history: peers.clone(),
        matching: peers.clone(),
        scheduler: peers.clone(),
        operator: peers.clone(),
        frontend: peers.clone(),
        stores: visibility::stores_with(visibility),
        hosts: peers.clone(),
        database: peers.clone(),
    };
    let handler = AdminHandler::new(&testing::config(settings), parts);
    (Arc::new(handler), peers)
}

fn handler() -> (Arc<dyn AdminService>, Arc<Peers>) {
    handler_with(&[])
}

fn execution(run_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: "workflow-id".into(),
        run_id: run_id.into(),
    })
}

#[track_caller]
fn assert_error<T: std::fmt::Debug>(
    result: Result<Response<T>, Status>,
    kind: &ErrorKind,
    message: &str,
) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(error.kind(), kind);
    assert_eq!(error.message(), message);
}

#[track_caller]
fn assert_invalid<T: std::fmt::Debug>(result: Result<Response<T>, Status>, message: &str) {
    assert_error(result, &ErrorKind::InvalidArgument, message);
}

mod batch;
mod dlq;
mod migration;

#[test]
fn resolves_archetypes() {
    let workflow = type_id::workflow_archetype_id();
    let scheduler = type_id::component_id("scheduler.scheduler").unwrap();
    assert_eq!(resolve_archetype("", 0).unwrap(), workflow);
    assert_eq!(
        resolve_archetype("scheduler.scheduler", 0).unwrap(),
        scheduler
    );
    assert_eq!(resolve_archetype("", scheduler).unwrap(), scheduler);
    assert_eq!(
        resolve_archetype("workflow.workflow", workflow).unwrap(),
        workflow
    );
    let message = |name, id| {
        resolve_archetype(name, id)
            .unwrap_err()
            .message()
            .to_owned()
    };
    assert_eq!(message("other", 0), "unknown archetype: other");
    assert_eq!(message("", 1), "unknown archetype ID: 1");
    assert_eq!(
        message("other", workflow),
        format!(
            "archetype mismatch: archetypeID ({workflow}) does not match archetype name (other), registered name workflow.workflow"
        )
    );
}

#[tokio::test]
async fn describes_clusters() {
    let (handler, peers) = handler();
    for (name, expected) in [("", CURRENT), ("other", "other")] {
        let request = DescribeClusterRequest {
            cluster_name: name.into(),
        };
        let response = handler.describe_cluster(Request::new(request)).await;
        let response = response.unwrap().into_inner();
        assert_eq!(response.cluster_name, expected);
        assert_eq!(response.persistence_store, "executions");
        assert_eq!(response.visibility_store, "first,second");
        assert_eq!(response.server_version, headers::SERVER_VERSION);
        assert_eq!(
            response.membership_info.unwrap().reachable_members,
            ["host"]
        );
    }
    for (page_size, used) in [(0, 100), (-1, 100), (7, 7)] {
        let request = ListClustersRequest {
            page_size,
            next_page_token: "token".into(),
        };
        let response = handler.list_clusters(Request::new(request)).await;
        let response = response.unwrap().into_inner();
        assert_eq!(response.clusters, [cluster("a")]);
        assert_eq!(response.next_page_token, "next");
        assert_eq!(peers.sent::<(i32, Vec<u8>)>(), (used, b"token".to_vec()));
    }
}

#[tokio::test]
async fn lists_cluster_members() {
    let (handler, peers) = handler();
    let list = |request| handler.list_cluster_members(Request::new(request));
    let response = list(ListClusterMembersRequest {
        rpc_address: "not an address".into(),
        last_heartbeat_within: Some(Default::default()),
        ..Default::default()
    });
    let response = response.await.unwrap().into_inner();
    assert_eq!(response.active_members[0].host_id, RUN_ID);
    assert_eq!(response.active_members[0].rpc_address, "127.0.0.1");
    assert_eq!(response.active_members[0].rpc_port, 7234);
    assert_eq!(response.next_page_token, "next");
    let sent = peers.sent::<GetClusterMembersRequest>();
    assert_eq!(sent.rpc_address_equals, None);
    assert_eq!(sent.last_heartbeat_within, None);
    assert_eq!(sent.host_id_equals, None);

    let response = list(ListClusterMembersRequest {
        rpc_address: "::1".into(),
        host_id: RUN_ID.into(),
        role: ServiceType::Matching as i32,
        ..Default::default()
    });
    response.await.unwrap();
    let sent = peers.sent::<GetClusterMembersRequest>();
    assert_eq!(sent.rpc_address_equals, "::1".parse().ok());
    assert_eq!(sent.host_id_equals.unwrap().len(), 16);
    assert!(sent.role_equals == ServiceType::Matching);

    list(ListClusterMembersRequest {
        last_heartbeat_within: Some(prost_types::Duration {
            seconds: i64::MAX,
            nanos: 0,
        }),
        ..Default::default()
    })
    .await
    .unwrap();
    let sent = peers.sent::<GetClusterMembersRequest>();
    assert_eq!(
        sent.last_heartbeat_within,
        Some(std::time::Duration::from_nanos(i64::MAX as u64))
    );

    let response = list(ListClusterMembersRequest {
        host_id: "x".into(),
        ..Default::default()
    });
    assert_invalid(
        response.await,
        r#"host ID "x" is not a valid UUID: invalid UUID length: 1"#,
    );
}

#[tokio::test]
async fn reads_namespaces_from_the_database() {
    let (handler, peers) = handler();
    let get = |attributes| handler.get_namespace(Request::new(GetNamespaceRequest { attributes }));
    let response = get(Some(Attributes::Namespace("name".into()))).await;
    let response = response.unwrap().into_inner();
    assert_eq!(response.info.unwrap().owner_email, "owner");
    assert_eq!(response.replication_config.unwrap().clusters.len(), 2);
    assert_eq!(response.config_version, 5);
    assert!(response.is_global_namespace);
    assert_eq!(
        peers.sent::<(String, String)>(),
        ("name".into(), String::new())
    );
    get(Some(Attributes::Id("id".into()))).await.unwrap();
    assert_eq!(
        peers.sent::<(String, String)>(),
        (String::new(), "id".into())
    );
    assert_invalid(get(None).await, "Request is nil.");
    let empty = get(Some(Attributes::Id(String::new()))).await;
    assert_invalid(empty, "Request is nil.");
}

#[tokio::test]
async fn describes_mutable_state() {
    let (handler, peers) = handler();
    let valid = DescribeMutableStateRequest {
        namespace: NAMESPACE.into(),
        execution: execution(RUN_ID),
        ..Default::default()
    };
    let response = handler.describe_mutable_state(Request::new(valid.clone()));
    let response = response.await.unwrap().into_inner();
    let shard = workflow_shard(NAMESPACE_ID, "workflow-id", 4);
    assert_eq!(response.shard_id, shard.to_string());
    assert_eq!(response.history_addr, format!("owner of {shard}"));
    assert_eq!(response.current_storage_usage, Some(STORAGE_USAGE));
    let sent = peers.sent::<history::DescribeMutableStateRequest>();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    assert_eq!(sent.archetype_id, type_id::workflow_archetype_id());

    let request = DescribeMutableStateRequest {
        execution: None,
        ..valid.clone()
    };
    let result = handler.describe_mutable_state(Request::new(request));
    assert_invalid(result.await, "Execution is not set on request.");
    let request = DescribeMutableStateRequest {
        archetype: "other".into(),
        ..valid
    };
    let result = handler.describe_mutable_state(Request::new(request));
    assert_invalid(result.await, "unknown archetype: other");
    assert!(peers.is_unused());
}

#[tokio::test]
async fn deletes_workflows_by_name_or_id_of_the_namespace() {
    let (handler, peers) = handler();
    let delete = |namespace: &str, namespace_id: &str| {
        let request = DeleteWorkflowExecutionRequest {
            namespace: namespace.into(),
            namespace_id: namespace_id.into(),
            execution: execution(""),
            ..Default::default()
        };
        handler.delete_workflow_execution(Request::new(request))
    };
    for (name, id, used) in [
        (NAMESPACE, "", NAMESPACE_ID),
        (NAMESPACE, NAMESPACE_ID, NAMESPACE_ID),
        ("", "deleted", "deleted"),
    ] {
        let response = delete(name, id).await.unwrap().into_inner();
        assert_eq!(response.warnings, ["warning"]);
        let sent = peers.sent::<history::ForceDeleteWorkflowExecutionRequest>();
        assert_eq!(sent.namespace_id, used);
        assert_eq!(sent.request.unwrap().execution, execution(""));
    }
    assert_invalid(delete("", "").await, "Namespace is not set on request.");
    assert!(delete(NAMESPACE, "other").await.is_err());
    assert!(peers.is_unused());
}

#[tokio::test]
async fn refreshes_tasks_and_reapplies_events() {
    let (handler, peers) = handler();
    let refresh = RefreshWorkflowTasksRequest {
        namespace_id: NAMESPACE_ID.into(),
        execution: execution(""),
        archetype: "scheduler.scheduler".into(),
        ..Default::default()
    };
    let result = handler.refresh_workflow_tasks(Request::new(refresh.clone()));
    result.await.unwrap();
    let sent = peers.sent::<history::RefreshWorkflowTasksRequest>();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    assert_eq!(
        Some(sent.archetype_id),
        type_id::component_id("scheduler.scheduler")
    );
    assert_eq!(sent.request, Some(refresh));

    let reapply = ReapplyEventsRequest {
        namespace_id: NAMESPACE_ID.into(),
        workflow_execution: execution(""),
        events: Some(DataBlob::default()),
    };
    let result = handler.reapply_events(Request::new(reapply.clone()));
    result.await.unwrap();
    let sent = peers.sent::<history::ReapplyEventsRequest>();
    assert_eq!(sent.request, Some(reapply.clone()));
    let request = ReapplyEventsRequest {
        events: None,
        ..reapply.clone()
    };
    let result = handler.reapply_events(Request::new(request)).await;
    assert_invalid(result, "WorkflowId is not set on request.");
    let request = ReapplyEventsRequest {
        workflow_execution: None,
        ..reapply
    };
    let result = handler.reapply_events(Request::new(request)).await;
    assert_invalid(result, "Execution is not set on request.");
}

#[tokio::test]
async fn checks_requests_for_raw_history() {
    let (handler, peers) = handler();
    let valid = GetWorkflowExecutionRawHistoryV2Request {
        namespace_id: NAMESPACE_ID.into(),
        execution: execution(RUN_ID),
        start_event_id: 1,
        maximum_page_size: 1,
        ..Default::default()
    };
    let get = |change: fn(&mut GetWorkflowExecutionRawHistoryV2Request)| {
        let mut request = valid.clone();
        change(&mut request);
        handler.get_workflow_execution_raw_history_v2(Request::new(request))
    };
    let response = get(|_| ()).await.unwrap().into_inner();
    assert_eq!(response.next_page_token, "next");
    let sent = peers.sent::<history::GetWorkflowExecutionRawHistoryV2Request>();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    assert_eq!(sent.request.as_ref(), Some(&valid));

    assert_invalid(
        get(|r| r.execution = None).await,
        "WorkflowId is not set on request.",
    );
    assert_invalid(get(|r| r.execution = execution("")).await, "Invalid RunId.");
    assert_invalid(
        get(|r| r.execution = execution("x")).await,
        "Invalid RunId.",
    );
    assert_invalid(get(|r| r.maximum_page_size = 0).await, "Invalid PageSize.");
    assert_invalid(
        get(|r| r.start_event_id = 0).await,
        "Invalid event query range.",
    );
    assert!(peers.is_unused());
}

#[tokio::test]
async fn lists_history_tasks_if_allowed() {
    let request = ListHistoryTasksRequest {
        shard_id: 1,
        task_range: Some(TaskRange::default()),
        ..Default::default()
    };
    let (allowed, peers) = handler();
    let response = allowed.list_history_tasks(Request::new(request.clone()));
    assert_eq!(response.await.unwrap().into_inner().next_page_token, "next");
    let sent = peers.sent::<history::ListTasksRequest>();
    assert_eq!(sent.request.as_ref(), Some(&request));
    let result = allowed
        .list_history_tasks(Request::new(Default::default()))
        .await;
    assert_invalid(result, "Task range is not set");

    let setting = (
        keys::ADMIN_ENABLE_LIST_HISTORY_TASKS.key(),
        Value::from(false),
    );
    let (disabled, peers) = handler_with(&[setting]);
    let error = disabled.list_history_tasks(Request::new(request)).await;
    let error = error.unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    assert!(peers.is_unused());
}

#[tokio::test]
async fn describes_history_hosts_by_one_selector() {
    let (handler, peers) = handler();
    let describe = |shard_id, namespace: &str, workflow_execution, host_address: &str| {
        let request = DescribeHistoryHostRequest {
            shard_id,
            namespace: namespace.into(),
            workflow_execution,
            host_address: host_address.into(),
        };
        handler.describe_history_host(Request::new(request))
    };
    let response = describe(1, "", None, "").await.unwrap().into_inner();
    assert_eq!(response.address, "host");
    assert_eq!(
        peers.sent::<history::DescribeHistoryHostRequest>().shard_id,
        1
    );
    describe(0, NAMESPACE, execution(""), "").await.unwrap();
    let sent = peers.sent::<history::DescribeHistoryHostRequest>();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    let message =
        "must provide one and only one: shard id or namespace & workflow id or host address";
    assert_invalid(describe(0, "", None, "").await, message);
    assert_invalid(describe(1, "", None, "host").await, message);
    assert_invalid(describe(0, "", execution(""), "").await, message);
    assert!(peers.is_unused());
}

#[tokio::test]
async fn forwards_tasks_and_queues() {
    let (handler, peers) = handler();
    let request = AddTasksRequest {
        shard_id: 3,
        tasks: vec![add_tasks_request::Task {
            category_id: 2,
            blob: Some(DataBlob::default()),
        }],
    };
    handler.add_tasks(Request::new(request)).await.unwrap();
    let sent = peers.sent::<history::AddTasksRequest>();
    assert_eq!(
        (sent.shard_id, sent.tasks.len(), sent.tasks[0].category_id),
        (3, 1, 2)
    );
    let request = ListQueuesRequest {
        queue_type: 2,
        page_size: 10,
        next_page_token: "token".into(),
    };
    let response = handler.list_queues(Request::new(request)).await.unwrap();
    let queue = response.into_inner().queues.remove(0);
    assert_eq!(
        (
            &*queue.queue_name,
            queue.message_count,
            queue.last_message_id
        ),
        ("queue", 2, 1)
    );
    let sent = peers.sent::<history::ListQueuesRequest>();
    assert_eq!((sent.queue_type, sent.page_size), (2, 10));
    let result = handler
        .get_dlq_replication_messages(Request::new(Default::default()))
        .await;
    assert_invalid(result, "Replication task info is not set.");
}

#[tokio::test]
async fn reads_tasks_of_task_queues() {
    let (handler, peers) = handler();
    for (min_pass, fair, max) in [(0, false, 9), (1, true, i64::MAX)] {
        let request = GetTaskQueueTasksRequest {
            namespace: NAMESPACE.into(),
            task_queue: "queue".into(),
            min_pass,
            max_task_id: 9,
            batch_size: 5,
            ..Default::default()
        };
        let response = handler.get_task_queue_tasks(Request::new(request)).await;
        assert_eq!(response.unwrap().into_inner().next_page_token, "next");
        let (table, sent) = peers.sent::<(bool, GetTasksRequest)>();
        assert_eq!(table, fair);
        assert_eq!(sent.exclusive_max_task_id, max);
        assert_eq!((&*sent.namespace_id, sent.page_size), (NAMESPACE_ID, 5));
    }
}

#[tokio::test]
async fn inspects_partitions() {
    let (handler, peers) = handler();
    let request = DescribeTaskQueuePartitionRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    };
    let response = handler
        .describe_task_queue_partition(Request::new(request))
        .await;
    assert_eq!(
        response.unwrap().into_inner().versions_info_internal.len(),
        1
    );
    let sent = peers.sent::<matching::DescribeTaskQueuePartitionRequest>();
    assert_eq!(sent.namespace_id, NAMESPACE_ID);
    assert!(sent.report_stats && sent.report_pollers && sent.report_internal_task_queue_status);
    let result = handler
        .describe_task_queue_partition(Request::new(Default::default()))
        .await;
    assert_invalid(result, "Namespace is not set on request.");

    let request = ForceUnloadTaskQueuePartitionRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    };
    let response = handler
        .force_unload_task_queue_partition(Request::new(request))
        .await;
    assert!(response.unwrap().into_inner().was_loaded);
    peers.sent::<matching::ForceUnloadTaskQueuePartitionRequest>();

    let request = GetTaskQueueUserDataRequest {
        namespace: NAMESPACE.into(),
        task_queue: "queue".into(),
        task_queue_type: TaskQueueType::Activity.into(),
        partition_id: 2,
    };
    let response = handler
        .get_task_queue_user_data(Request::new(request))
        .await;
    let response = response.unwrap().into_inner();
    assert_eq!(
        (response.version, response.user_data),
        (3, Some(user_data()))
    );
    let sent = peers.sent::<matching::GetTaskQueueUserDataRequest>();
    assert_eq!(sent.task_queue, "/_sys/queue/2");
    assert_eq!(sent.last_known_ephemeral_data_version, -1);
}

#[tokio::test]
async fn gets_search_attributes_from_the_operator() {
    let (handler, peers) = handler();
    let request = GetSearchAttributesRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    };
    let response = handler.get_search_attributes(Request::new(request)).await;
    assert_eq!(response.unwrap().into_inner().mapping["Text01"], "TEXT");
    let sent = peers.sent::<operator::ListSearchAttributesRequest>();
    assert_eq!(sent.namespace, NAMESPACE);
}
