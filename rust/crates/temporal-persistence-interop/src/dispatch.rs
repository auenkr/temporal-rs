//! Calls the store method a request names.

use std::sync::Arc;
use std::time::Duration;

use prost::Message as _;
use serde_json::{Map, Value, json};
use temporal_persistence::store::*;
use temporal_persistence::types::*;
use temporal_persistence::{DataBlob, Result};

use crate::go_json::{Go, blob, blob_list, bytes, history_tasks, mutable_state, time};

pub struct Stores {
    shard: Arc<dyn ShardStore>,
    task: Arc<dyn TaskStore>,
    fair_task: Arc<dyn TaskStore>,
    metadata: Arc<dyn MetadataStore>,
    cluster: Arc<dyn ClusterMetadataStore>,
    execution: Arc<dyn ExecutionStore>,
    queue: Arc<dyn Queue>,
    queue_v2: Arc<dyn QueueV2>,
    nexus: Arc<dyn NexusEndpointStore>,
}

pub fn done(result: Result<()>) -> Result<Value> {
    result.map(|()| Value::Null)
}

fn role(v: i64) -> ServiceType {
    ServiceType::from_i64(v).expect("service type")
}

fn namespace(n: &GetNamespaceResponse) -> Value {
    json!({
        "Namespace": blob(&n.namespace),
        "IsGlobal": n.is_global,
        "NotificationVersion": n.notification_version,
    })
}

fn update_namespace(a: Go<'_>) -> UpdateNamespaceRequest {
    UpdateNamespaceRequest {
        id: a.string("Id"),
        name: a.string("Name"),
        namespace: a.blob("Namespace"),
        notification_version: a.i64("NotificationVersion"),
        is_global: a.bool("IsGlobal"),
    }
}

fn cluster_metadata(c: &ClusterMetadata) -> Value {
    json!({ "ClusterMetadata": blob(&c.cluster_metadata), "Version": c.version })
}

fn queue_messages(messages: &[QueueMessage]) -> Value {
    messages
        .iter()
        .map(|m| {
            json!({
                "queue_type": m.queue_type,
                "message_id": m.id,
                "message_payload": bytes(&m.data),
                "message_encoding": m.encoding,
            })
        })
        .collect()
}

pub fn queues(response: &ListQueuesResponse) -> Value {
    let queues = response.queues.iter().map(|q| {
        json!({
            "QueueName": q.queue_name,
            "MessageCount": q.message_count,
            "LastMessageID": q.last_message_id,
        })
    });
    json!({
        "Queues": queues.collect::<Value>(),
        "NextPageToken": bytes(&response.next_page_token),
    })
}

fn queue_metadata(m: &QueueMetadata) -> Value {
    json!({ "Blob": blob(&m.blob), "Version": m.version })
}

fn nexus_endpoint(e: &NexusEndpoint) -> Value {
    json!({ "ID": e.id, "Version": e.version, "Data": blob(&e.data) })
}

pub fn members_request(a: Go<'_>) -> GetClusterMembersRequest {
    let within = u64::try_from(a.i64("LastHeartbeatWithin")).expect("duration");
    let started = a.time("SessionStartedAfter");
    let host_id = a.bytes("HostIDEquals");
    let address = a.str("RPCAddressEquals");
    GetClusterMembersRequest {
        last_heartbeat_within: (within > 0).then(|| Duration::from_nanos(within)),
        rpc_address_equals: (!address.is_empty()).then(|| address.parse().expect("IP address")),
        host_id_equals: (!host_id.is_empty()).then_some(host_id),
        role_equals: role(a.i64("RoleEquals")),
        // Go's zero time is in the year 1.
        session_started_after: (started.timestamp() > -62_135_596_800).then_some(started),
        next_page_token: a.bytes("NextPageToken"),
        page_size: a.i32("PageSize"),
    }
}

pub fn members(response: &GetClusterMembersResponse) -> Value {
    let members = response.active_members.iter().map(|m| {
        json!({
            "Role": m.role as i32,
            "HostID": bytes(&m.host_id),
            "RPCAddress": m.rpc_address.map(|a| a.to_string()).unwrap_or_default(),
            "RPCPort": m.rpc_port,
            "SessionStart": time(m.session_start),
            "LastHeartbeat": time(m.last_heartbeat),
            "RecordExpiry": time(m.record_expiry),
        })
    });
    json!({
        "ActiveMembers": members.collect::<Value>(),
        "NextPageToken": bytes(&response.next_page_token),
    })
}

pub fn membership(a: Go<'_>) -> UpsertClusterMembershipRequest {
    let expiry = u64::try_from(a.i64("RecordExpiry")).expect("duration");
    UpsertClusterMembershipRequest {
        role: role(a.i64("Role")),
        host_id: a.bytes("HostID"),
        rpc_address: a.str("RPCAddress").parse().expect("IP address"),
        rpc_port: a.i32("RPCPort").try_into().expect("port"),
        session_start: a.time("SessionStart"),
        record_expiry: Duration::from_nanos(expiry),
    }
}

impl Stores {
    pub fn new(factory: &dyn DataStoreFactory) -> Result<Self> {
        Ok(Self {
            shard: factory.new_shard_store()?,
            task: factory.new_task_store()?,
            fair_task: factory.new_fair_task_store()?,
            metadata: factory.new_metadata_store()?,
            cluster: factory.new_cluster_metadata_store()?,
            execution: factory.new_execution_store()?,
            queue: factory.new_queue(NAMESPACE_REPLICATION_QUEUE_TYPE)?,
            queue_v2: factory.new_queue_v2()?,
            nexus: factory.new_nexus_endpoint_store()?,
        })
    }

    /// `method` is `Store.Method`, with Go's names.
    pub async fn call(&self, method: &str, args: &Value) -> Result<Value> {
        let a = Go(args);
        let (store, method) = method.split_once('.').expect("Store.Method");
        match store {
            "Shard" => self.shard(method, a).await,
            "Task" => task(&*self.task, method, a).await,
            "FairTask" => task(&*self.fair_task, method, a).await,
            "Metadata" => self.metadata(method, a).await,
            "ClusterMetadata" => self.cluster_metadata(method, a).await,
            "Execution" => self.execution(method, a).await,
            "History" => self.history(method, a).await,
            "Queue" => self.queue(method, a).await,
            "QueueV2" => self.queue_v2(method, a).await,
            "Nexus" => self.nexus(method, a).await,
            _ => panic!("unknown store {store}"),
        }
    }

    async fn shard(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let shard_id = a.i32("ShardID");
        match method {
            "GetOrCreateShard" => {
                let info = a.opt_blob("ShardInfo").map(|info| {
                    let range_id = a.i64("RangeID");
                    let create = move || Ok((range_id, info));
                    Box::new(create) as CreateShardInfo
                });
                let request = GetOrCreateShardRequest {
                    shard_id,
                    create_shard_info: info,
                };
                let info = self.shard.get_or_create_shard(request).await?;
                Ok(json!({ "ShardInfo": blob(&info) }))
            }
            "UpdateShard" => {
                let request = UpdateShardRequest {
                    shard_id,
                    range_id: a.i64("RangeID"),
                    owner: a.string("Owner"),
                    shard_info: a.blob("ShardInfo"),
                    previous_range_id: a.i64("PreviousRangeID"),
                };
                done(self.shard.update_shard(&request).await)
            }
            "AssertShardOwnership" => {
                let request = AssertShardOwnershipRequest {
                    shard_id,
                    range_id: a.i64("RangeID"),
                };
                done(self.shard.assert_shard_ownership(&request).await)
            }
            _ => panic!("unknown method {method}"),
        }
    }

    async fn metadata(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let store = &self.metadata;
        match method {
            "CreateNamespace" => {
                let request = CreateNamespaceRequest {
                    id: a.string("ID"),
                    name: a.string("Name"),
                    namespace: a.blob("Namespace"),
                    is_global: a.bool("IsGlobal"),
                };
                store.create_namespace(&request).await?;
                Ok(json!({ "ID": request.id }))
            }
            "GetNamespace" => {
                let request = GetNamespaceRequest {
                    id: a.string("ID"),
                    name: a.string("Name"),
                };
                Ok(namespace(&store.get_namespace(&request).await?))
            }
            "UpdateNamespace" => done(store.update_namespace(&update_namespace(a)).await),
            "RenameNamespace" => {
                let request = RenameNamespaceRequest {
                    update: update_namespace(a),
                    previous_name: a.string("PreviousName"),
                };
                done(store.rename_namespace(&request).await)
            }
            "DeleteNamespace" => done(store.delete_namespace(a.str("ID")).await),
            "DeleteNamespaceByName" => done(store.delete_namespace_by_name(a.str("Name")).await),
            "ListNamespaces" => {
                let response = store.list_namespaces(&a.page("NextPageToken")).await?;
                Ok(json!({
                    "Namespaces": response.namespaces.iter().map(namespace).collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "GetMetadata" => Ok(json!({ "NotificationVersion": store.get_metadata().await? })),
            _ => panic!("unknown method {method}"),
        }
    }

    async fn cluster_metadata(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let store = &self.cluster;
        let name = a.str("ClusterName");
        match method {
            "ListClusterMetadata" => {
                let response = store
                    .list_cluster_metadata(&a.page("NextPageToken"))
                    .await?;
                let clusters = response.cluster_metadata.iter().map(cluster_metadata);
                Ok(json!({
                    "ClusterMetadata": clusters.collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "GetClusterMetadata" => Ok(cluster_metadata(&store.get_cluster_metadata(name).await?)),
            "SaveClusterMetadata" => {
                let request = SaveClusterMetadataRequest {
                    cluster_name: name.into(),
                    cluster_metadata: a.blob("ClusterMetadata"),
                    version: a.i64("Version"),
                };
                Ok(store.save_cluster_metadata(&request).await?.into())
            }
            "DeleteClusterMetadata" => done(store.delete_cluster_metadata(name).await),
            "GetClusterMembers" => {
                let response = store.get_cluster_members(&members_request(a)).await?;
                Ok(members(&response))
            }
            "UpsertClusterMembership" => {
                done(store.upsert_cluster_membership(&membership(a)).await)
            }
            "PruneClusterMembership" => done(store.prune_cluster_membership().await),
            _ => panic!("unknown method {method}"),
        }
    }

    async fn execution(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let store = &self.execution;
        let shard_id = a.i32("ShardID");
        let range_id = a.i64("RangeID");
        let archetype_id = a.u32("ArchetypeID");
        match method {
            "CreateWorkflowExecution" => {
                let request = CreateWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    mode: match a.i64("Mode") {
                        0 => CreateWorkflowMode::BrandNew,
                        1 => CreateWorkflowMode::UpdateCurrent,
                        2 => CreateWorkflowMode::BypassCurrent,
                        mode => panic!("unknown mode {mode}"),
                    },
                    previous_run_id: a.string("PreviousRunID"),
                    previous_last_write_version: a.i64("PreviousLastWriteVersion"),
                    archetype_id,
                    check_run_already_exists: a.bool("CheckRunAlreadyExists"),
                    new_workflow_snapshot: a.snapshot("NewWorkflowSnapshot"),
                    new_workflow_new_events: a.append_requests("NewWorkflowNewEvents"),
                };
                store.create_workflow_execution(&request).await?;
                Ok(json!({}))
            }
            "UpdateWorkflowExecution" => {
                let request = UpdateWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    mode: match a.i64("Mode") {
                        0 => UpdateWorkflowMode::UpdateCurrent,
                        1 => UpdateWorkflowMode::BypassCurrent,
                        2 => UpdateWorkflowMode::IgnoreCurrent,
                        mode => panic!("unknown mode {mode}"),
                    },
                    archetype_id,
                    check_run_already_exists: a.bool("CheckRunAlreadyExists"),
                    update_workflow_mutation: a.mutation("UpdateWorkflowMutation"),
                    update_workflow_new_events: a.append_requests("UpdateWorkflowNewEvents"),
                    new_workflow_snapshot: a.opt_snapshot("NewWorkflowSnapshot"),
                    new_workflow_new_events: a.append_requests("NewWorkflowNewEvents"),
                };
                done(store.update_workflow_execution(&request).await)
            }
            "ConflictResolveWorkflowExecution" => {
                let request = ConflictResolveWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    mode: match a.i64("Mode") {
                        0 => ConflictResolveWorkflowMode::UpdateCurrent,
                        1 => ConflictResolveWorkflowMode::BypassCurrent,
                        mode => panic!("unknown mode {mode}"),
                    },
                    archetype_id,
                    reset_workflow_snapshot: a.snapshot("ResetWorkflowSnapshot"),
                    reset_workflow_new_events: a.append_requests("ResetWorkflowEventsNewEvents"),
                    new_workflow_snapshot: a.opt_snapshot("NewWorkflowSnapshot"),
                    new_workflow_new_events: a.append_requests("NewWorkflowEventsNewEvents"),
                    current_workflow_mutation: a.opt_mutation("CurrentWorkflowMutation"),
                    current_workflow_new_events: a
                        .append_requests("CurrentWorkflowEventsNewEvents"),
                };
                done(store.conflict_resolve_workflow_execution(&request).await)
            }
            "SetWorkflowExecution" => {
                let request = SetWorkflowExecutionRequest {
                    shard_id,
                    range_id,
                    archetype_id,
                    set_workflow_snapshot: a.snapshot("SetWorkflowSnapshot"),
                };
                done(store.set_workflow_execution(&request).await)
            }
            "DeleteWorkflowExecution" => {
                done(store.delete_workflow_execution(&a.workflow_key()).await)
            }
            "DeleteCurrentWorkflowExecution" => {
                let key = a.workflow_key();
                done(store.delete_current_workflow_execution(&key).await)
            }
            "GetCurrentExecution" => {
                let response = store.get_current_execution(&a.workflow_key()).await?;
                let state = DataBlob::proto3(response.execution_state.encode_to_vec());
                Ok(json!({ "RunID": response.run_id, "State": blob(&state) }))
            }
            "GetWorkflowExecution" => {
                let response = store.get_workflow_execution(&a.workflow_key()).await?;
                Ok(json!({
                    "State": mutable_state(&response.state),
                    "DBRecordVersion": response.db_record_version,
                }))
            }
            "ListConcreteExecutions" => {
                let page = a.page("PageToken");
                let response = store.list_concrete_executions(shard_id, &page).await?;
                Ok(json!({
                    "States": response.states.iter().map(mutable_state).collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "AddHistoryTasks" => {
                let request = AddHistoryTasksRequest {
                    shard_id,
                    range_id,
                    namespace_id: a.string("NamespaceID"),
                    workflow_id: a.string("WorkflowID"),
                    archetype_id,
                    tasks: a.tasks(),
                };
                done(store.add_history_tasks(&request).await)
            }
            "GetHistoryTasks" => Ok(history_tasks(
                &store.get_history_tasks(&a.get_tasks()).await?,
            )),
            "CompleteHistoryTask" => done(store.complete_history_task(&a.complete_task()).await),
            "RangeCompleteHistoryTasks" => {
                let request = a.range_complete_tasks();
                done(store.range_complete_history_tasks(&request).await)
            }
            _ => self.replication_dlq(method, a).await,
        }
    }

    async fn replication_dlq(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let store = &self.execution;
        let source_cluster_name = a.string("SourceClusterName");
        match method {
            "PutReplicationTaskToDLQ" => {
                let request = PutReplicationTaskToDlqRequest {
                    shard_id: a.i32("ShardID"),
                    source_cluster_name,
                    task_id: a.i64("TaskID"),
                    task_info: a.blob("TaskInfoBlob"),
                };
                done(store.put_replication_task_to_dlq(&request).await)
            }
            "GetReplicationTasksFromDLQ" | "IsReplicationDLQEmpty" => {
                let request = GetReplicationTasksFromDlqRequest {
                    source_cluster_name,
                    request: a.get_tasks(),
                };
                if method == "IsReplicationDLQEmpty" {
                    return Ok(store.is_replication_dlq_empty(&request).await?.into());
                }
                let response = store.get_replication_tasks_from_dlq(&request).await?;
                Ok(history_tasks(&response))
            }
            "DeleteReplicationTaskFromDLQ" => {
                let request = DeleteReplicationTaskFromDlqRequest {
                    source_cluster_name,
                    request: a.complete_task(),
                };
                done(store.delete_replication_task_from_dlq(&request).await)
            }
            "RangeDeleteReplicationTaskFromDLQ" => {
                let request = RangeDeleteReplicationTaskFromDlqRequest {
                    source_cluster_name,
                    request: a.range_complete_tasks(),
                };
                done(store.range_delete_replication_task_from_dlq(&request).await)
            }
            _ => panic!("unknown method {method}"),
        }
    }

    async fn history(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let store = &self.execution;
        let shard_id = a.i32("ShardID");
        let branch_token = a.bytes("BranchToken");
        match method {
            "AppendHistoryNodes" => done(store.append_history_nodes(&a.append_request()).await),
            "DeleteHistoryNodes" => {
                let request = DeleteHistoryNodesRequest {
                    branch_token,
                    shard_id,
                    branch_info: a.branch("BranchInfo"),
                    node_id: a.i64("NodeID"),
                    transaction_id: a.i64("TransactionID"),
                };
                done(store.delete_history_nodes(&request).await)
            }
            "ReadHistoryBranch" => {
                let request = ReadHistoryBranchRequest {
                    branch_token,
                    branch_id: a.string("BranchID"),
                    min_node_id: a.i64("MinNodeID"),
                    max_node_id: a.i64("MaxNodeID"),
                    page_size: a.i32("PageSize"),
                    next_page_token: a.bytes("NextPageToken"),
                    shard_id,
                    metadata_only: a.bool("MetadataOnly"),
                    reverse_order: a.bool("ReverseOrder"),
                };
                let response = store.read_history_branch(&request).await?;
                let nodes = response.nodes.iter().map(|n| {
                    json!({
                        "NodeID": n.node_id,
                        "TransactionID": n.transaction_id,
                        "PrevTransactionID": n.prev_transaction_id,
                        "Events": blob(&n.events),
                    })
                });
                Ok(json!({
                    "Nodes": nodes.collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "ForkHistoryBranch" => {
                let request = ForkHistoryBranchRequest {
                    new_branch_token: a.bytes("NewBranchToken"),
                    fork_branch_info: a.branch("ForkBranchInfo"),
                    tree_info: a.blob("TreeInfo"),
                    fork_node_id: a.i64("ForkNodeID"),
                    new_branch_id: a.string("NewBranchID"),
                    info: a.string("Info"),
                    shard_id,
                };
                done(store.fork_history_branch(&request).await)
            }
            "DeleteHistoryBranch" => {
                let ranges = a.list("BranchRanges").map(|r| DeleteHistoryBranchRange {
                    branch_id: r.string("BranchId"),
                    begin_node_id: r.i64("BeginNodeId"),
                });
                let request = DeleteHistoryBranchRequest {
                    branch_token,
                    branch_info: a.branch("BranchInfo"),
                    shard_id,
                    branch_ranges: ranges.collect(),
                };
                done(store.delete_history_branch(&request).await)
            }
            "GetHistoryTreeContainingBranch" => {
                let infos = store
                    .get_history_tree_containing_branch(shard_id, &branch_token)
                    .await?;
                Ok(json!({ "TreeInfos": blob_list(&infos) }))
            }
            "GetAllHistoryTreeBranches" => {
                let page = a.page("NextPageToken");
                let response = store.get_all_history_tree_branches(&page).await?;
                let branches = response.branches.iter().map(|b| {
                    json!({
                        "TreeID": b.tree_id,
                        "BranchID": b.branch_id,
                        "Encoding": b.encoding,
                        "Data": bytes(&b.data),
                    })
                });
                Ok(json!({
                    "Branches": branches.collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            _ => panic!("unknown method {method}"),
        }
    }

    async fn queue(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let queue = &self.queue;
        let (first, last) = (a.i64("FirstMessageID"), a.i64("LastMessageID"));
        let metadata = || QueueMetadata {
            blob: a.blob("Blob"),
            version: a.i64("Version"),
        };
        match method {
            "Init" => done(queue.init(&a.blob("Blob")).await),
            "EnqueueMessage" => done(queue.enqueue_message(&a.blob("Blob")).await),
            "ReadMessages" => {
                let messages = queue.read_messages(last, a.i32("MaxCount")).await?;
                Ok(queue_messages(&messages))
            }
            "DeleteMessagesBefore" => done(queue.delete_messages_before(a.i64("MessageID")).await),
            "UpdateAckLevel" => done(queue.update_ack_level(&metadata()).await),
            "GetAckLevels" => Ok(queue_metadata(&queue.get_ack_levels().await?)),
            "EnqueueMessageToDLQ" => {
                Ok(queue.enqueue_message_to_dlq(&a.blob("Blob")).await?.into())
            }
            "ReadMessagesFromDLQ" => {
                let page = a.page("PageToken");
                let (messages, token) = queue
                    .read_messages_from_dlq(first, last, page.page_size, &page.next_page_token)
                    .await?;
                Ok(json!({ "Messages": queue_messages(&messages), "Token": bytes(&token) }))
            }
            "DeleteMessageFromDLQ" => done(queue.delete_message_from_dlq(a.i64("MessageID")).await),
            "RangeDeleteMessagesFromDLQ" => {
                done(queue.range_delete_messages_from_dlq(first, last).await)
            }
            "DeleteUnchangedMessagesFromDLQ" => {
                let messages: Vec<_> = a
                    .list("Messages")
                    .map(|m| QueueMessage {
                        queue_type: m.i32("queue_type"),
                        id: m.i64("message_id"),
                        data: m.bytes("message_payload"),
                        encoding: m.string("message_encoding"),
                    })
                    .collect();
                let deleted = queue.delete_unchanged_messages_from_dlq(&messages).await?;
                Ok(deleted.into())
            }
            "UpdateDLQAckLevel" => done(queue.update_dlq_ack_level(&metadata()).await),
            "GetDLQAckLevels" => Ok(queue_metadata(&queue.get_dlq_ack_levels().await?)),
            _ => panic!("unknown method {method}"),
        }
    }

    async fn queue_v2(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let queue = &self.queue_v2;
        let queue_type = a.i32("QueueType");
        let name = a.str("QueueName");
        match method {
            "EnqueueMessage" => {
                let id = queue
                    .enqueue_message(queue_type, name, &a.blob("Blob"))
                    .await?;
                Ok(json!({ "Metadata": { "ID": id } }))
            }
            "ReadMessages" => {
                let page = a.page("NextPageToken");
                let response = queue.read_messages(queue_type, name, &page).await?;
                let messages = response
                    .messages
                    .iter()
                    .map(|m| json!({ "MetaData": { "ID": m.id }, "Data": blob(&m.data) }));
                Ok(json!({
                    "Messages": messages.collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "CreateQueue" => {
                queue.create_queue(queue_type, name).await?;
                Ok(json!({}))
            }
            "RangeDeleteMessages" => {
                let max = a.get("InclusiveMaxMessageMetadata").i64("ID");
                let deleted = queue.range_delete_messages(queue_type, name, max).await?;
                Ok(deleted.map_or(Value::Null, |n| json!({ "MessagesDeleted": n })))
            }
            "ListQueues" => {
                let page = a.page("NextPageToken");
                let response = queue.list_queues(queue_type, &page).await?;
                Ok(queues(&response))
            }
            _ => panic!("unknown method {method}"),
        }
    }

    async fn nexus(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let store = &self.nexus;
        let table_version = a.i64("LastKnownTableVersion");
        match method {
            "CreateOrUpdateNexusEndpoint" => {
                let endpoint = a.get("Endpoint");
                let endpoint = NexusEndpoint {
                    id: endpoint.string("ID"),
                    version: endpoint.i64("Version"),
                    data: endpoint.blob("Data"),
                };
                let result = store.create_or_update_nexus_endpoint(table_version, &endpoint);
                done(result.await)
            }
            "DeleteNexusEndpoint" => done(
                store
                    .delete_nexus_endpoint(table_version, a.str("ID"))
                    .await,
            ),
            "GetNexusEndpoint" => Ok(nexus_endpoint(
                &store.get_nexus_endpoint(a.str("ID")).await?,
            )),
            "ListNexusEndpoints" => {
                let request = ListNexusEndpointsRequest {
                    last_known_table_version: table_version,
                    next_page_token: a.bytes("NextPageToken"),
                    page_size: a.i32("PageSize"),
                };
                let response = store.list_nexus_endpoints(&request).await?;
                Ok(json!({
                    "TableVersion": response.table_version,
                    "Endpoints": response.endpoints.iter().map(nexus_endpoint).collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            _ => panic!("unknown method {method}"),
        }
    }
}

async fn task(store: &dyn TaskStore, method: &str, a: Go<'_>) -> Result<Value> {
    let namespace_id = a.string("NamespaceID");
    let task_queue = a.string("TaskQueue");
    let task_type = a.i32("TaskType");
    let range_id = a.i64("RangeID");
    match method {
        "CreateTaskQueue" => {
            let request = CreateTaskQueueRequest {
                namespace_id,
                task_queue,
                task_type,
                range_id,
                task_queue_info: a.blob("TaskQueueInfo"),
                task_queue_kind: a.i32("TaskQueueKind"),
                expiry_time: a.timestamp("ExpiryTime"),
            };
            done(store.create_task_queue(&request).await)
        }
        "GetTaskQueue" => {
            let request = GetTaskQueueRequest {
                namespace_id,
                task_queue,
                task_type,
            };
            let response = store.get_task_queue(&request).await?;
            Ok(json!({
                "RangeID": response.range_id,
                "TaskQueueInfo": blob(&response.task_queue_info),
            }))
        }
        "UpdateTaskQueue" => {
            let request = UpdateTaskQueueRequest {
                namespace_id,
                task_queue,
                task_type,
                range_id,
                task_queue_info: a.blob("TaskQueueInfo"),
                task_queue_kind: a.i32("TaskQueueKind"),
                expiry_time: a.timestamp("ExpiryTime"),
                prev_range_id: a.i64("PrevRangeID"),
            };
            store.update_task_queue(&request).await?;
            Ok(json!({}))
        }
        "ListTaskQueue" => {
            let request = ListTaskQueueRequest {
                page_size: a.i32("PageSize"),
                page_token: a.bytes("PageToken"),
            };
            let response = store.list_task_queue(&request).await?;
            let items = response
                .items
                .iter()
                .map(|i| json!({ "TaskQueue": blob(&i.task_queue_info), "RangeID": i.range_id }));
            Ok(json!({
                "Items": items.collect::<Value>(),
                "NextPageToken": bytes(&response.next_page_token),
            }))
        }
        "DeleteTaskQueue" => {
            let key = a.get("TaskQueue");
            let request = DeleteTaskQueueRequest {
                namespace_id: key.string("NamespaceID"),
                task_queue: key.string("TaskQueueName"),
                task_type: key.i32("TaskQueueType"),
                range_id,
            };
            done(store.delete_task_queue(&request).await)
        }
        "CreateTasks" => {
            let tasks = a.list("Tasks").map(|t| CreateTask {
                task_pass: t.i64("TaskPass"),
                task_id: t.i64("TaskId"),
                expiry_time: t.timestamp("ExpiryTime"),
                task: t.blob("Task"),
                subqueue: t.u32("Subqueue"),
            });
            let request = CreateTasksRequest {
                namespace_id,
                task_queue,
                task_type,
                range_id,
                task_queue_info: a.blob("TaskQueueInfo"),
                tasks: tasks.collect(),
                update_metadata: a.bool("UpdateMetadata"),
            };
            let response = store.create_tasks(&request).await?;
            Ok(json!({ "UpdatedMetadata": response.updated_metadata }))
        }
        "GetTasks" => {
            let request = GetTasksRequest {
                namespace_id,
                task_queue,
                task_type,
                inclusive_min_pass: a.i64("InclusiveMinPass"),
                inclusive_min_task_id: a.i64("InclusiveMinTaskID"),
                exclusive_max_task_id: a.i64("ExclusiveMaxTaskID"),
                subqueue: a.u32("Subqueue"),
                page_size: a.i32("PageSize"),
                use_limit: a.bool("UseLimit"),
                next_page_token: a.bytes("NextPageToken"),
            };
            let response = store.get_tasks(&request).await?;
            Ok(json!({
                "Tasks": blob_list(&response.tasks),
                "NextPageToken": bytes(&response.next_page_token),
            }))
        }
        "CompleteTasksLessThan" => {
            let request = CompleteTasksLessThanRequest {
                namespace_id,
                task_queue_name: a.string("TaskQueueName"),
                task_type,
                exclusive_max_pass: a.i64("ExclusiveMaxPass"),
                exclusive_max_task_id: a.i64("ExclusiveMaxTaskID"),
                subqueue: a.u32("Subqueue"),
                limit: a.i32("Limit"),
                condition_range_id: a.i64("ConditionRangeID"),
            };
            Ok(store.complete_tasks_less_than(&request).await?.into())
        }
        "GetTaskQueueUserData" => {
            let data = store
                .get_task_queue_user_data(&namespace_id, &task_queue)
                .await?;
            Ok(json!({ "Version": data.version, "UserData": blob(&data.user_data) }))
        }
        "UpdateTaskQueueUserData" => update_user_data(store, namespace_id, a).await,
        "ListTaskQueueUserDataEntries" => {
            let request = ListTaskQueueUserDataEntriesRequest {
                namespace_id,
                page_size: a.i32("PageSize"),
                next_page_token: a.bytes("NextPageToken"),
            };
            let response = store.list_task_queue_user_data_entries(&request).await?;
            let entries = response.entries.iter().map(|e| {
                json!({ "TaskQueue": e.task_queue, "Data": blob(&e.data), "Version": e.version })
            });
            Ok(json!({
                "Entries": entries.collect::<Value>(),
                "NextPageToken": bytes(&response.next_page_token),
            }))
        }
        "GetTaskQueuesByBuildId" => {
            let build_id = a.str("BuildID");
            let queues = store.get_task_queues_by_build_id(&namespace_id, build_id);
            Ok(queues.await?.into())
        }
        "CountTaskQueuesByBuildId" => {
            let build_id = a.str("BuildID");
            let count = store.count_task_queues_by_build_id(&namespace_id, build_id);
            Ok(count.await?.into())
        }
        _ => panic!("unknown method {method}"),
    }
}

/// Answers with the output fields even if the update failed, since Go callers read them then too.
async fn update_user_data(store: &dyn TaskStore, namespace_id: String, a: Go<'_>) -> Result<Value> {
    let updates = a.object("Updates").map(|(name, u)| {
        let update = TaskQueueUserDataUpdate {
            version: u.i64("Version"),
            user_data: u.blob("UserData"),
            build_ids_added: u.strings("BuildIdsAdded"),
            build_ids_removed: u.strings("BuildIdsRemoved"),
            ..TaskQueueUserDataUpdate::default()
        };
        (name.clone(), update)
    });
    let mut request = UpdateTaskQueueUserDataRequest {
        namespace_id,
        updates: updates.collect(),
    };
    let result = store.update_task_queue_user_data(&mut request).await;
    let updates = request.updates.iter().map(|(name, u)| {
        let output = json!({
            "Applied": u.applied,
            "Conflicting": u.conflicting,
            "ConflictVersion": u.conflict_version,
        });
        (name.clone(), output)
    });
    Ok(json!({
        "Updates": updates.collect::<Map<_, _>>(),
        "Error": result.err().map(|e| crate::go_json::error(&e)),
    }))
}
