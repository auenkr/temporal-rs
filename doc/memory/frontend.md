# Frontend service

Port of `go/service/frontend`. Go paths are relative to `go/`. Rust: `rust/crates/temporal-frontend`.

Status values in the tables: **no** = returns UNIMPLEMENTED, **partial** = see the note in the row,
**yes** = ported with its Go unit tests. Update the row in the commit that changes it.

## Start and stop

`service/frontend/service.go`, wiring in `fx.go`.

- Registers health, WorkflowService, AdminService, OperatorService and gRPC reflection. Starts the
  version checker, admin, operator and workflow handlers, then serves gRPC, then HTTP if the service has
  an HTTP port, then joins membership (`membershipMonitor.Start()`).
- Health names are not all the proto package names: `temporal.api.workflowservice.v1.WorkflowService`,
  `temporal.api.operatorservice.v1.OperatorService`, `temporal.api.adminservice.v1.AdminService`.
- Stop: health to NOT_SERVING, membership draining, sleep `ShutdownFailHealthCheckDuration`, stop
  handlers, close visibility, graceful stop of gRPC and HTTP for at most
  max(1s, `ShutdownDrainDuration`).
- `internal-frontend` is the same service with the internode TLS and server options.

## Unary interceptor chain

`GrpcServerOptionsProvider` in `fx.go`. Outermost first. The HTTP API calls handlers in process through
this same chain (`inlineClientConn` in `http_api_server.go`).

| # | Interceptor | Behaviour that callers can see |
|---|---|---|
| 1 | MaskInternalErrorDetails | If enabled for the namespace, Unknown and Internal become `something went wrong, please retry (<hash>)` |
| 2 | ServiceError | Catches panics; serialization errors become DataLoss; long messages are cut with `... <truncated>` |
| 3 | FrontendServiceError | ShardOwnershipLost: Unavailable `shard unavailable, please backoff and retry`. DataLoss: Unavailable `internal history service error`, except Admin RefreshWorkflowTasks. ResourceExhausted sets `X-Resource-Exhausted-Cause` and `X-Resource-Exhausted-Scope` |
| 4 | RoutingKey | WorkflowService only. Business ID from the `request_header` proto annotation (`routing_key_extractor_gen.go`), then fallbacks (ById requests, task token, multi-operation, worker requests) |
| 5 | NamespaceValidator.NamespaceValidate | Resolves the namespace, from the task token where the request has none |
| 6 | NamespaceLog | |
| 7 | ServerMetricsContextInjector | |
| 8 | Authorization | Drops inbound principal headers. `Request unauthorized.` Also authorizes target namespaces of cross-namespace commands in RespondWorkflowTaskCompleted |
| 9 | NamespaceHandover | WorkflowService only. Waits for handover to end until 100 ms before the deadline |
| 10 | Redirection | WorkflowService only. Headers `xdc-redirection`, `xdc-redirection-api`, `xdc-redirection-source-cell`; policies noop, selected-apis-forwarding, all-apis-forwarding |
| 11 | RetryDelayFloor | Adds RetryInfo to the configured ResourceExhausted errors |
| 12 | Telemetry | Operation tags have the prefix `Operator` or `Admin` for those services |
| 13 | Health | WorkflowService and OperatorService: Unavailable `Frontend is not healthy yet` |
| 14 | NamespaceValidator.StateValidation | Allowed namespace states per API; token and request must agree |
| 15 | ConcurrentRequestLimit | `namespace concurrent poller limit exceeded` (CONCURRENT_LIMIT, NAMESPACE) |
| 16 | NamespaceRateLimit | `namespace rate limit exceeded` (RPS_LIMIT, NAMESPACE); polls may wait for a token |
| 17 | RateLimit | `service rate limit exceeded` (scope SYSTEM) |
| 18 | SDKVersion | Records client names and versions, checks support |
| 19 | CallerInfo | |
| 20 | SlowRequestLogger | Skips polls |
| 21 | ChasmVisibility | |
| 22 | ContextMetadata | Trailers `contextmetadata-bin` and legacy `contextmetadata-<key>` when enabled |
| 23 | custom interceptors, then optional fault injection | |
| 24 | Retryable | Innermost: retries the handler |

Streams: Authorization, Telemetry, custom, fault injection.

Namespace validation errors (InvalidArgument), from `common/rpc/interceptor/namespace_validator.go`:
`Namespace not set on request.`, `Only one of namespace name or Id should be set on request.`,
`Namespace length exceeds limit.`, `Task token not set on request.`,
`Operation requested with a token from a different namespace.`, `Error deserializing task token.`

Default allowed states are REGISTERED and DEPRECATED; Start-type APIs need REGISTERED; AdminService
accepts all four. The per-API exceptions and the handover allowlist (keyed by full method) are in the
same file. Rate limit priorities are in `service/frontend/configs/quotas.go`, which also has
pseudo-methods for long polls (`PollWorkflowExecutionHistory`, `PollActivityExecutionDescription`).

### The chain in Rust

`rust/crates/temporal-frontend/src/chain.rs` has the whole chain as one `Chain`, not as a list of
interceptors. `Intercepted<T>` wraps the implementation of a service, and `build.rs` generates its
methods. Handlers find the namespace, claims and deadline in the `RequestInfo` extension of a request.

| Module | Content |
|---|---|
| `chain.rs` | order, authorization, health, caller info, retries, masking and truncation of errors, panics |
| `chain/namespaces.rs` | name from task token, state check, waiting for the end of a handover |
| `chain/redirect.rs` | redirection policies, calls to other clusters |
| `chain/limits.rs` | rate per host and namespace, concurrent long polls |
| `chain/telemetry.rs` | request, error and action metrics, error log |
| `chain/sdk_versions.rs` | versions of SDKs seen |

Not ported yet:

- User latency and context metadata, which history sends in trailers.
- Workflow tags in logs, except the workflow ID if it is a field of the request.
- The certificate thumbprint in the debug log; fault injection and custom interceptors.
- The CHASM visibility and health aggregator interceptors.

Known differences from Go:

- If a client cancels, tonic drops the request, so its latency and error are not recorded.
- Errors of a stream after it was opened are not counted.
- The resource-exhausted headers come in a response with trailers only. Go clients see them as trailers.
- The message of every panic starts with `panic: `. Go leaves that out if the value is an error.
- Go recognizes errors of its own limits by identity. Rust compares values, and received errors never
  equal local ones.
- A failed namespace lookup returns its real error, see `namespace.md`.

There is no test of the log of slow requests.

## Tokens

Messages of `temporal.server.api.token.v1`, plain proto bytes with no envelope or version
(`common/tasktoken/serializer.go`). Go and Rust frontends must read each other's tokens.

| Token | Message | Used by |
|---|---|---|
| Workflow and activity task | `Task` | Respond\*, RecordActivityTaskHeartbeat |
| Query task | `QueryTask` | RespondQueryTaskCompleted |
| Nexus task | `NexusTask` | RespondNexusTaskCompleted, RespondNexusTaskFailed |
| History page | `HistoryContinuation` | GetWorkflowExecutionHistory and its reverse |
| Raw history page | `RawHistoryContinuation` | Admin GetWorkflowExecutionRawHistory(V2) |
| Nexus callback | `NexusOperationCompletion` | callback header |

Visibility, namespace and matching page tokens are opaque: pass them through unchanged.
History tokens are built and read by the history service (`service/history/api`), so the frontend passes them through too.

## HTTP API

`http_api_server.go`. Same address and TLS as gRPC, port `httpPort`.

- Each route below also exists under `/api/v1`. There, `/cluster/namespaces` is `/api/v1/namespaces`,
  `/cluster/nexus/endpoints` is `/api/v1/nexus/endpoints`, and `/cluster` is `/api/v1/cluster-info`.
  POST bodies map to the whole request (`body: "*"`).
- Body limit 4 MB. `?pretty` and `?noPayloadShorthand` (any value) replace Accept with
  `application/json+pretty`, `application/json+no-payload-shorthand` or
  `application/json+pretty+no-payload-shorthand`. Shorthand payloads are the default.
- Forwarded headers: the grpc-gateway defaults, `Authorization-Extras`, `X-Forwarded-For`, `client-name`,
  `client-version` and `httpAdditionalForwardedHeaders` (a trailing `*` matches a prefix).
  Default client name is `server-http` with the server version.
- Hosts outside the allowed list get 403 `{"code": 7, "message": "Host not allowed"}`. Other errors are
  the gRPC status as JSON with the grpc-gateway HTTP code.

Routes outside the protos, tried before the proto routes:

| Route | Status | Go source |
|---|---|---|
| `/namespaces/{namespace}/task-queues/{task_queue}/nexus-services/...` | no | `nexus_operation_http_handler.go` |
| `/nexus/endpoints/{endpoint}/services/...` | no | `nexus_operation_http_handler.go` |
| `/namespaces/{namespace}/nexus/callback` | no | `nexus_completion_http_handler.go` |
| `/nexus/callback` | no | `nexus_completion_http_handler.go` |
| GET `/swagger.json` (OpenAPI 2), GET `/openapi.yaml` (OpenAPI 3) | no | `openapi_http_handler.go`; 429 when rate limited |

## RPCs and HTTP routes

From the `service.proto` files at the pinned API version. The status is that of the gRPC handler. HTTP is
partially implemented for public unary methods on the plaintext frontend. RPCs with status `no` answer `UNIMPLEMENTED`.

Handlers call the other services through `workflow_handler::Services`: the generated server traits as
`Arc<dyn ...>`, and optionally `MatchingRoutes`, which avoids double requests to a matching host. They read
visibility and the metadata of the cluster through `workflow_handler::Stores`. What differs from Go:

- Archived histories are not read. ListArchivedWorkflowExecutions checks configuration but lacks an archiver.
- An abandoned poll is cancelled in the background, not before the method returns.
- When the service stops, it waits up to one second for these cancels before it closes its clients
  (`WorkflowHandler::poll_tasks`). Without the wait every restart logged "Failed to cancel outstanding
  poller", and matching kept polls that nobody read.
- Sizes of failures are those of prost. The warning about large payloads is not rate limited.
- When the time for a query is over, tonic answers `CANCELLED`, which the handler turns into Go's
  `DEADLINE_EXCEEDED`.

### WorkflowService (123 RPCs, 216 HTTP bindings)

| RPC | Status | HTTP |
|---|---|---|
| RegisterNamespace | partial | POST `/cluster/namespaces` |
| DescribeNamespace | partial | GET `/cluster/namespaces/{namespace}` |
| ListNamespaces | partial | GET `/cluster/namespaces` |
| UpdateNamespace | partial | POST `/cluster/namespaces/{namespace}/update` |
| DeprecateNamespace | partial |  |
| StartWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_id}` |
| ExecuteMultiOperation | yes |  |
| GetWorkflowExecutionHistory | yes | GET `/namespaces/{namespace}/workflows/{execution.workflow_id}/history` |
| GetWorkflowExecutionHistoryReverse | yes | GET `/namespaces/{namespace}/workflows/{execution.workflow_id}/history-reverse` |
| PollWorkflowTaskQueue | yes |  |
| RespondWorkflowTaskCompleted | yes |  |
| RespondWorkflowTaskFailed | yes |  |
| PollActivityTaskQueue | yes |  |
| RecordActivityTaskHeartbeat | yes | POST `/namespaces/{namespace}/activity-heartbeat` |
| RecordActivityTaskHeartbeatById | yes | POST `/namespaces/{namespace}/activities/{activity_id}/heartbeat`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/heartbeat` |
| RespondActivityTaskCompleted | yes | POST `/namespaces/{namespace}/activity-complete` |
| RespondActivityTaskCompletedById | yes | POST `/namespaces/{namespace}/activities/{activity_id}/complete`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/complete` |
| RespondActivityTaskFailed | yes | POST `/namespaces/{namespace}/activity-fail` |
| RespondActivityTaskFailedById | yes | POST `/namespaces/{namespace}/activities/{activity_id}/fail`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/fail` |
| RespondActivityTaskCanceled | yes | POST `/namespaces/{namespace}/activity-resolve-as-canceled` |
| RespondActivityTaskCanceledById | yes | POST `/namespaces/{namespace}/activities/{activity_id}/resolve-as-canceled`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/resolve-as-canceled` |
| RequestCancelWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/cancel` |
| SignalWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/signal/{signal_name}` |
| SignalWithStartWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_id}/signal-with-start/{signal_name}` |
| ResetWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/reset` |
| TerminateWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/terminate` |
| DeleteWorkflowExecution | yes |  |
| ListOpenWorkflowExecutions | yes |  |
| ListClosedWorkflowExecutions | yes |  |
| ListWorkflowExecutions | yes | GET `/namespaces/{namespace}/workflows` |
| ListArchivedWorkflowExecutions | partial | GET `/namespaces/{namespace}/archived-workflows` |
| ScanWorkflowExecutions | yes |  |
| CountWorkflowExecutions | yes | GET `/namespaces/{namespace}/workflow-count` |
| GetSearchAttributes | yes |  |
| RespondQueryTaskCompleted | yes |  |
| ResetStickyTaskQueue | yes |  |
| ShutdownWorker | yes |  |
| QueryWorkflow | yes | POST `/namespaces/{namespace}/workflows/{execution.workflow_id}/query/{query.query_type}` |
| DescribeWorkflowExecution | yes | GET `/namespaces/{namespace}/workflows/{execution.workflow_id}` |
| DescribeTaskQueue | yes | GET `/namespaces/{namespace}/task-queues/{task_queue.name}` |
| GetClusterInfo | yes | GET `/cluster` |
| GetSystemInfo | yes | GET `/system-info` |
| ListTaskQueuePartitions | yes |  |
| CreateSchedule | partial | POST `/namespaces/{namespace}/schedules/{schedule_id}` |
| DescribeSchedule | partial | GET `/namespaces/{namespace}/schedules/{schedule_id}` |
| UpdateSchedule | partial | POST `/namespaces/{namespace}/schedules/{schedule_id}/update` |
| PatchSchedule | partial | POST `/namespaces/{namespace}/schedules/{schedule_id}/patch` |
| ListScheduleMatchingTimes | partial | GET `/namespaces/{namespace}/schedules/{schedule_id}/matching-times` |
| DeleteSchedule | partial | DELETE `/namespaces/{namespace}/schedules/{schedule_id}` |
| ListSchedules | partial | GET `/namespaces/{namespace}/schedules` |
| CountSchedules | partial | GET `/namespaces/{namespace}/schedule-count` |
| UpdateWorkerBuildIdCompatibility | yes |  |
| GetWorkerBuildIdCompatibility | yes | GET `/namespaces/{namespace}/task-queues/{task_queue}/worker-build-id-compatibility` |
| UpdateWorkerVersioningRules | yes |  |
| GetWorkerVersioningRules | yes | GET `/namespaces/{namespace}/task-queues/{task_queue}/worker-versioning-rules` |
| GetWorkerTaskReachability | yes | GET `/namespaces/{namespace}/worker-task-reachability` |
| DescribeDeployment | unsupported in Go | GET `/namespaces/{namespace}/deployments/{deployment.series_name}/{deployment.build_id}` |
| DescribeWorkerDeploymentVersion | partial | GET `/namespaces/{namespace}/worker-deployment-versions/{deployment_version.deployment_name}/{deployment_version.build_id}` |
| ListDeployments | unsupported in Go | GET `/namespaces/{namespace}/deployments` |
| GetDeploymentReachability | unsupported in Go | GET `/namespaces/{namespace}/deployments/{deployment.series_name}/{deployment.build_id}/reachability` |
| GetCurrentDeployment | unsupported in Go | GET `/namespaces/{namespace}/current-deployment/{series_name}` |
| SetCurrentDeployment | unsupported in Go | POST `/namespaces/{namespace}/current-deployment/{deployment.series_name}` |
| SetWorkerDeploymentCurrentVersion | partial | POST `/namespaces/{namespace}/worker-deployments/{deployment_name}/set-current-version` |
| DescribeWorkerDeployment | partial | GET `/namespaces/{namespace}/worker-deployments/{deployment_name}` |
| DeleteWorkerDeployment | partial | DELETE `/namespaces/{namespace}/worker-deployments/{deployment_name}` |
| DeleteWorkerDeploymentVersion | partial | DELETE `/namespaces/{namespace}/worker-deployment-versions/{deployment_version.deployment_name}/{deployment_version.build_id}` |
| SetWorkerDeploymentRampingVersion | partial | POST `/namespaces/{namespace}/worker-deployments/{deployment_name}/set-ramping-version` |
| ListWorkerDeployments | partial | GET `/namespaces/{namespace}/worker-deployments` |
| CreateWorkerDeployment | partial | POST `/namespaces/{namespace}/worker-deployments/{deployment_name}` |
| CreateWorkerDeploymentVersion | partial | POST `/namespaces/{namespace}/worker-deployment-versions/{deployment_version.deployment_name}` |
| UpdateWorkerDeploymentVersionComputeConfig | partial | POST `/namespaces/{namespace}/worker-deployment-versions/{deployment_version.deployment_name}/{deployment_version.build_id}/update-compute-config` |
| ValidateWorkerDeploymentVersionComputeConfig | partial | POST `/namespaces/{namespace}/worker-deployment-versions/{deployment_version.deployment_name}/{deployment_version.build_id}/validate-compute-config` |
| UpdateWorkerDeploymentVersionMetadata | partial | POST `/namespaces/{namespace}/worker-deployment-versions/{deployment_version.deployment_name}/{deployment_version.build_id}/update-metadata` |
| SetWorkerDeploymentManager | partial | POST `/namespaces/{namespace}/worker-deployments/{deployment_name}/set-manager` |
| UpdateWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/update/{request.input.name}` |
| PollWorkflowExecutionUpdate | yes |  |
| StartBatchOperation | partial | POST `/namespaces/{namespace}/batch-operations/{job_id}` |
| StopBatchOperation | partial | POST `/namespaces/{namespace}/batch-operations/{job_id}/stop` |
| DescribeBatchOperation | partial | GET `/namespaces/{namespace}/batch-operations/{job_id}` |
| ListBatchOperations | partial | GET `/namespaces/{namespace}/batch-operations` |
| PollNexusTaskQueue | yes |  |
| RespondNexusTaskCompleted | yes |  |
| RespondNexusTaskFailed | yes |  |
| UpdateActivityOptions | yes | POST `/namespaces/{namespace}/activities-deprecated/update-options` |
| UpdateWorkflowExecutionOptions | yes | POST `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/update-options` |
| PauseActivity | yes | POST `/namespaces/{namespace}/activities-deprecated/pause` |
| UnpauseActivity | yes | POST `/namespaces/{namespace}/activities-deprecated/unpause` |
| ResetActivity | yes | POST `/namespaces/{namespace}/activities-deprecated/reset` |
| CreateWorkflowRule | partial | POST `/namespaces/{namespace}/workflow-rules` |
| DescribeWorkflowRule | partial | GET `/namespaces/{namespace}/workflow-rules/{rule_id}` |
| DeleteWorkflowRule | partial | DELETE `/namespaces/{namespace}/workflow-rules/{rule_id}` |
| ListWorkflowRules | partial | GET `/namespaces/{namespace}/workflow-rules` |
| TriggerWorkflowRule | unsupported in Go | POST `/namespaces/{namespace}/workflows/{execution.workflow_id}/trigger-rule` |
| RecordWorkerHeartbeat | yes | POST `/namespaces/{namespace}/workers/heartbeat` |
| ListWorkers | yes | GET `/namespaces/{namespace}/workers` |
| CountWorkers | yes | GET `/namespaces/{namespace}/worker-count` |
| UpdateTaskQueueConfig | yes | POST `/namespaces/{namespace}/task-queues/{task_queue}/update-config` |
| FetchWorkerConfig | yes | POST `/namespaces/{namespace}/workers/fetch-config` |
| UpdateWorkerConfig | yes | POST `/namespaces/{namespace}/workers/update-config` |
| DescribeWorker | yes | GET `/namespaces/{namespace}/workers/describe/{worker_instance_key}` |
| PauseWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_id}/pause` |
| UnpauseWorkflowExecution | yes | POST `/namespaces/{namespace}/workflows/{workflow_id}/unpause` |
| StartActivityExecution | partial | POST `/namespaces/{namespace}/activities/{activity_id}` |
| StartNexusOperationExecution | partial | POST `/namespaces/{namespace}/nexus-operations/{operation_id}` |
| DescribeActivityExecution | partial | GET `/namespaces/{namespace}/activities/{activity_id}` |
| DescribeNexusOperationExecution | partial | GET `/namespaces/{namespace}/nexus-operations/{operation_id}` |
| PollActivityExecution | partial | GET `/namespaces/{namespace}/activities/{activity_id}/outcome` |
| PollNexusOperationExecution | partial | GET `/namespaces/{namespace}/nexus-operations/{operation_id}/poll` |
| ListActivityExecutions | partial | GET `/namespaces/{namespace}/activities` |
| ListNexusOperationExecutions | partial | GET `/namespaces/{namespace}/nexus-operations` |
| CountActivityExecutions | partial | GET `/namespaces/{namespace}/activity-count` |
| CountNexusOperationExecutions | partial | GET `/namespaces/{namespace}/nexus-operation-count` |
| RequestCancelActivityExecution | partial | POST `/namespaces/{namespace}/activities/{activity_id}/cancel` |
| RequestCancelNexusOperationExecution | partial | POST `/namespaces/{namespace}/nexus-operations/{operation_id}/cancel` |
| TerminateActivityExecution | partial | POST `/namespaces/{namespace}/activities/{activity_id}/terminate` |
| DeleteActivityExecution | partial |  |
| PauseActivityExecution | partial | POST `/namespaces/{namespace}/activities/{activity_id}/pause`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/pause` |
| ResetActivityExecution | partial | POST `/namespaces/{namespace}/activities/{activity_id}/reset`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/reset` |
| UnpauseActivityExecution | partial | POST `/namespaces/{namespace}/activities/{activity_id}/unpause`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/unpause` |
| UpdateActivityExecutionOptions | partial | POST `/namespaces/{namespace}/activities/{activity_id}/update-options`<br>POST `/namespaces/{namespace}/workflows/{workflow_id}/activities/{activity_id}/update-options` |
| TerminateNexusOperationExecution | partial | POST `/namespaces/{namespace}/nexus-operations/{operation_id}/terminate` |
| DeleteNexusOperationExecution | partial |  |
| PollWorkflowExecutionTimeSkipping | yes | GET `/namespaces/{namespace}/workflows/{workflow_execution.workflow_id}/time-skipping/poll` |

### OperatorService (15 RPCs, 12 HTTP bindings)

| RPC | Status | HTTP |
|---|---|---|
| AddSearchAttributes | partial |  |
| RemoveSearchAttributes | partial |  |
| ListSearchAttributes | partial | GET `/cluster/namespaces/{namespace}/search-attributes` |
| DeleteNamespace | no |  |
| SoftDeleteNamespace | no |  |
| RestoreNamespace | no |  |
| DescribeNamespaceRestore | partial |  |
| AddOrUpdateRemoteCluster | no |  |
| RemoveRemoteCluster | yes |  |
| ListClusters | yes |  |
| GetNexusEndpoint | yes | GET `/cluster/nexus/endpoints/{id}` |
| CreateNexusEndpoint | yes | POST `/cluster/nexus/endpoints` |
| UpdateNexusEndpoint | yes | POST `/cluster/nexus/endpoints/{id}/update` |
| DeleteNexusEndpoint | yes | DELETE `/cluster/nexus/endpoints/{id}` |
| ListNexusEndpoints | yes | GET `/cluster/nexus/endpoints` |

### AdminService (52 RPCs, 0 HTTP bindings)

| RPC | Status |
|---|---|
| RebuildMutableState | yes |
| ImportWorkflowExecution | no |
| DescribeMutableState | yes |
| DescribeHistoryHost | yes |
| GetShard | yes |
| CloseShard | yes |
| ListHistoryTasks | yes |
| RemoveTask | yes |
| GetWorkflowExecutionRawHistoryV2 | yes |
| GetWorkflowExecutionRawHistory | yes |
| GetReplicationMessages | yes |
| GetNamespaceReplicationMessages | yes |
| ApplyNamespaceMutation | no |
| GetDLQReplicationMessages | yes |
| ReapplyEvents | yes |
| AddSearchAttributes | yes |
| RemoveSearchAttributes | yes |
| GetSearchAttributes | yes |
| DescribeCluster | yes |
| ListClusters | yes |
| ListClusterMembers | yes |
| AddOrUpdateRemoteCluster | no |
| RemoveRemoteCluster | yes |
| GetDLQMessages | yes |
| PurgeDLQMessages | yes |
| MergeDLQMessages | partial |
| RefreshWorkflowTasks | yes |
| StartAdminBatchOperation | partial |
| ResendReplicationTasks | no |
| GetTaskQueueTasks | yes |
| DeleteWorkflowExecution | yes |
| StreamWorkflowReplicationMessages | no |
| GetNamespace | yes |
| GetRemoteClusterNamespace | no |
| ApplyRemoteClusterNamespaceRepair | no |
| GetDLQTasks | yes |
| PurgeDLQTasks | yes |
| MergeDLQTasks | yes |
| DescribeDLQJob | yes |
| CancelDLQJob | yes |
| AddTasks | yes |
| ListQueues | yes |
| DeepHealthCheck | no |
| SyncWorkflowState | yes |
| GenerateLastHistoryReplicationTasks | yes |
| DescribeTaskQueuePartition | yes |
| ForceUnloadTaskQueuePartition | yes |
| GetTaskQueueUserData | yes |
| MigrateSchedule | partial |
| ListExecutions | yes |
| CountExecutions | yes |
| CloseNamespaceRestore | no |

The handlers are in `temporal-frontend/src/admin_handler.rs`. They get the hosts and the tables through the
traits `Hosts` and `Database`, which `temporal-server/src/services/frontend/admin.rs` implements. What is not
obvious from Go:

- Search attribute methods call OperatorService of this cluster through its frontend, as Go does. So
  they are authorized and limited twice.
- An archetype is checked against the components that Go's frontend registers. The Rust list is
  `COMPONENTS` in `temporal-chasm/src/type_id.rs`. Extend it when Go registers a new library.
- GetTaskQueueTasks reads the table for fairness if `min_pass` is set, and then ignores `max_task_id`.
- DeleteWorkflowExecution accepts a namespace ID without a name, because the namespace may be gone.

`evals/cmd/evals/admin_reads.go` asks both frontends of the namespace swap fixture the same. It does not
send CloseShard, RemoveTask, AddTasks or changes of search attributes that would succeed; only unit tests
and the errors cover those.

### M5 integration on M3

The persistence interop server shares the SQL factory between managers and
registries. Keep the visibility dispatch before the raw store fallback.
The persistence workflow discovers namespace-store changes through the interop
crate dependency. Its eval wrapper requires the Go registry, cluster metadata
and search attribute comparisons to pass on each database.
The uncommitted namespace RPC work from the m5-namespaces checkout is preserved
separately on worker/m5-namespaces-snapshot for follow-up.

### Namespace RPC follow-up

Register, describe, list and deprecate are routed via WorkflowHandler::with_namespaces.
Update, restore and workflow rule modules were absent from the recovered checkout.
The server's services::frontend::workflow_service constructor wraps WorkflowService
with Intercepted, publishes health and selects the public or internode listener.
It still needs production history, matching, replication, archival and visibility
dependencies before adding frontend to IMPLEMENTED. Operator, admin and HTTP
endpoints are not registered by this constructor.

### Namespace interoperability fixture

The namespace-smoke workflow starts Go matching, history, frontend and worker,
registers a namespace, swaps the frontend to the Rust namespace_frontend example,
then returns to Go. The example uses the server startup, auth chain and SQL
namespace handler. Only local namespace operations are exposed. The fixture
checks all four health services during the Rust phase and Go AdminService
membership before and after it. It does not establish full frontend support.

A renamed Nexus endpoint keeps its first name reserved in the memory of matching, even after it is
deleted (`nexusEndpointClient.UpdateNexusEndpoint` only adds the new name; Rust does the same). The fixture
asks both frontends in front of one matching service, so each pass uses its own endpoint names. The first run
without this failed with AlreadyExists (51571897214), which was no difference between the frontends.

### Workflow round trip

On worker/m5-workflow the frontend fixture uses WorkflowHandler, with M1
ClientFactory history and matching clients, SQL visibility, and the namespace
registry for queue routing and search attributes. The harness creates an
isolated normal task queue, starts a workflow, polls with a deadline, sends a
completion command using the returned token, and reads all five expected
events. After the Go frontend replaces Rust, the harness compares both complete
histories using proto.Equal. The same Go history, matching and worker processes
stay up throughout. CHASM worker state, remote clusters and archival are outside
the fixture.

### Production CLI coverage

The public frontend is registered for single-cluster SQL gRPC use. Registration
selects the Rust server in production evals and does not assert interchangeability.
The workflow table describes handler implementations. A handler marked yes can
still require a backend that is unavailable in this binary.

- AdminService has 30 of 52 methods behind the same authorization chain. The
  others use generated UNIMPLEMENTED defaults. OperatorService has 8 of 15: SQL search attribute add,
  remove and list, and the five Nexus endpoint methods. Those write through matching and read the
  database (`nexus_endpoints.rs`); `endpoint_answers.go` in the evals compares them with Go.
  Reflection, HTTP and internal-frontend are not registered.
- Global namespace replication is rejected at startup. Archive destinations
  have no provider, and archived history cannot be read. CHASM worker state
  calls, including the heartbeat path, have no backend.
- Global namespace updates, schedules, worker deployment administration and other
  workflow rows marked no remain unimplemented. The fixture is retained for
  its Go → Rust → Go checks independently of production evals.

The namespace swap fixture starts the Go worker against Go first. Production
eval 51505778029 instead cold-started the Go SDK against Rust and hit
RST_STREAM PROTOCOL_ERROR. Go's membership resolver URL has no path, so
grpc-go uses an empty :authority. The h2 parser rejects this before tonic can
dispatch GetSystemInfo. The production branch tests a scoped local h2 patch
without changing peer configuration or Go code.

### Cold startup evidence

Run 51507861093 compared raw HPACK headers on Go and Rust. Both accepted
ordinary and empty authorities. Rust rejected malformed, repeated, ambiguous
Host and non-gRPC empty cases with PROTOCOL_ERROR. On a cold start with the
Go worker, run 51507860660 logged an empty decoded gRPC authority and the
upstream rejection reason "empty string". The request then reached tonic
and exposed the need to accept gzip on the gRPC services. The Go peer
configuration is unchanged. The h2 override is experimental.

The production path exposes Health Check/Watch, WorkflowService handlers
listed above, and part of AdminService. Registered handlers forward
workflow start, poll, completion and history reads to the shared history
and matching clients. Run 51504179892 exercised these methods through the
fixture, including a Go read of the same five events after the swap. This
does not verify every endpoint or establish production cold-start parity.

Run 51510467275 verified cold startup of the public Rust server with Go peers.
13/14 core scenarios passed. RestartWorker failed on StartBatchOperation.
The follow-up f7c400d adds all four workflow batch methods. The methods use
the public authorization chain and the namespace batch feature flag. Start
checks selector exclusivity, per-namespace execution and concurrency limits,
standalone operation gates, reset and activity options. Explicit lists use
the input as durable storage and optionally include a complete memo copy.
Stop requires a matching workflow type, queue, division and pinned run ID.
The Go worker still executes these jobs. Standalone activity and Nexus
operations need downstream APIs that this frontend does not yet provide.

The restart_worker eval stops the service, rejects stopping an ordinary
workflow, inspects and stops an explicit job, then queues a visibility-based
signal. It requires zero signal events while offline. After restart it checks
the workflow result, two activity completions and the query job's counts.

### Dispatch inventory

Evals runs `python3 evals/scripts/frontend-inventory.py` and uploads
`frontend-rpcs.tsv`. It compares the pinned Workflow and Operator API
declarations and Go's Admin proto with production routes, the handler
macro and explicit trait methods. A handler can still lack a backend or
reject a variant. A tonic-default method returns UNIMPLEMENTED. An
unregistered service has no route. The script does not infer implementation
from generated interceptor methods.

At f7c400d the totals were Workflow 70 of 123, Admin 1 of 52, Operator
unregistered (15 methods). Missing groups include namespace updates,
archived listing, schedules, deployments, workflow rules, standalone
activities and standalone Nexus operations. Only DescribeCluster is
explicit on Admin. See the per-method tables above for details.

The operator branch adds local UpdateNamespace and SQL AddSearchAttributes,
RemoveSearchAttributes and ListSearchAttributes. This brings dispatch to
71/123 Workflow, 3/15 Operator and 1/52 Admin. These RPCs share Intercepted
and the configured authorizer. Namespace admin is required for updates,
adds and removals. Listing requires reader access. Batch mutations require
writer access, and batch reads require reader access.

Updates read the metadata version before reading the namespace, preserve
unknown fields and use the expected version on write. SQL aliases map
preallocated fields from refreshed cluster metadata to names in the
namespace config. The eval compares persisted updates, rejected retention,
reserved names and idempotent alias add/list/remove with Go. Global
promotion, cross-cluster writes and Elasticsearch mapping are out of scope
for the registered single-cluster SQL server.

Search attribute RPCs read and change the namespace with requests to the cluster's own frontend, as
`updateNamespaceAliases` in `operator_handler.go` does. So each change takes a token from the
limit for RPCs that can cause namespace replication (20 per second and host, burst 40) and passes the
authorizer again. Rust first called the namespace handler directly, which skipped both.

The all-Go baseline in run 51520024863 hit that limit: with the update and alias checks inside
`namespace_registration`, an iteration of 16 ms took six tokens, so the eighth one failed. The checks
now are scenarios of their own that pause between iterations. The limit itself is checked by
`namespace_rate_limit`: the size of the burst, cause, scope and message, and that adding a search
attribute counts. Run 51533643304 showed that Go hides a single rejection there: the innermost
interceptor repeats the handler after 200 ms if it returns Unavailable, and by then there are new
tokens. So the scenario keeps taking the tokens while it adds the attribute. Those requests need a new
namespace each: one namespace has its own limit (10 per second, burst 100), which comes first and also
counts what the host's limit rejects. With one name the requests stopped there (run 51537867754).

### Production frontend integration on fde652f

Evals 51515064957 verified f7c400d against Go peers, including the offline
explicit job and the completed signal job after restart. All 14 scenarios
passed for Go, Rust frontend and the combined registry (frontend only).
The integration retains the h2 override as an isolated commit, the authority
probes, the workflow swap fixture and the RPC inventory. It excludes the
unrelated CHASM changes inherited by the prototype. The follow-up Operator
and local UpdateNamespace changes are separate. Evals 51515880627 passed
all 14 scenarios for that follow-up on e94569a, including the additional
metadata and alias checks. Neither result establishes a pass for a new SHA.

### Worker payload contract

CheckBatchWire reads history from the service, requires json/protobuf on
WorkflowExecutionStarted and binary/protobuf on ActivityTaskScheduled,
decodes both with the pinned Go SDK and compares namespace ID, operation
type and request. The worker supplies retry and heartbeat defaults on the
outer input. The upserted batch_operation_stats memo must be json/plain
and contain both NumSuccess and NumFailure even when failure count is zero.
Use scenarios.CheckBatchWire(ctx, cli, job, count) after completion in
the worker CLI eval. The frontend fallback reads the first start payload
when the complete explicit execution list could not fit in memo.

### Standalone batch targets

The follow-up branch wires ten more WorkflowService RPCs (81/123 explicit
handlers); the nine after it make 90/123. Admin has 30/52. SQL count/list use FarmHash Fingerprint32 of activity.activity
or nexusoperation.operation, with namespace-scoped CHASM queries. Map
ActivityId and OperationId to WorkflowId, and ExecutionStatus to
TemporalLowCardinalityKeyword01. The Go libraries use TemporalKeyword01
for ActivityType or Endpoint, then 02 through 04 for Service, Operation
and RequestId. Activity also overrides TaskQueue and ExecutionTime.

RequestCancel, Terminate and Delete send the frontend request and namespace
ID to the CHASM services on the owning History shard. They reuse the same
routing, connection pool, retry and metrics layers as workflow operations.
The Activity gate and Nexus gate (also requires CHASM) are independent.
The namespace swap fixture creates targets on Go before checking filtered,
paginated reads and mutations through Rust.

Start, describe, poll, pause, unpause, reset and update options of standalone
activities are in `workflow_handler/standalone_activities.rs`. Describe and
poll of standalone Nexus operations are in `standalone.rs`; starting one is in
`standalone_nexus.rs`. A start looks up the endpoint in
`temporal_nexus::endpoint_registry`, which the frontend service starts and stops.
The registry has no lookup by ID yet: the HTTP handlers for Nexus need it.
Things to know:

- Search attributes of a start are only checked. History gets the aliases.
- Operator commands without a workflow ID are off by default
  (`history.enableStandaloneActivityOperatorCommands`). With a workflow ID
  they are always sent on.
- The mask of an option update is compared in camel case, so both
  `retry_policy` and `retryPolicy` are accepted.
- `standalone_reads.go` sends the same requests to both frontends and
  compares responses and errors, including error details.

ListWorkerDeployments uses the same visibility query as matching's registration
limit. During continue-as-new, retain the newest raw start time per deployment
within each page, preserving first occurrence order and the store token. A
missing memo is a startup race. A malformed memo skips that row. The other
worker deployment RPCs still need the worker deployment client.

Keep a separate namespace for the deprecation check. The second Go frontend
reloads namespace state on startup. If the standalone namespace is deprecated
between passes, its start RPCs fail before request validation on Go.
The poll shutdown test needs the concrete Setup handler for its task tracker.

DescribeWorkerDeployment queries the deployment workflow through History with
query type describe-deployment. A deleted workflow can return QueryFailed
before closing. Translate that case and a missing workflow to the same
deployment-specific NotFound. Compare empty, oversized and missing names
in standalone_reads.go. Dedicated deployment read limits and retry policy
still need verification against the Go client.

The deployment describe budget uses per-namespace RPS divided by the number
of available frontend members. The burst ratio applies after division. List
does not consume describe tokens. The limiter test uses two members and two
namespaces to check both sharing and isolation.

Frontend swap run 51575565627 passed at 57c019f6. The two implementations
matched 131 Admin, 75 Nexus endpoint and 57 standalone answers. This run
predates the worker deployment checks.

Run 51576968761 passed on d36009ac. The standalone comparison increased to
61 answers including ListWorkerDeployments and three DescribeWorkerDeployment
cases. This verifies an empty page and validation/missing deployment errors,
not populated deployment state. Deployment updates use one UUID per logical
update including across retries. SetManagerIdentity returns a conflict token
from application failure details on errNoChange.

Compute config updates use "_update_compute_config_" plus the caller's
request ID (or one generated UUID). Missing workflows must identify both
the build ID and deployment name. The comparison only targets absent
deployments to avoid mutating state between the frontend swaps.

Both delete RPCs target the parent deployment workflow. DeleteWorkerDeployment
absorbs History NotFound. DeleteWorkerDeploymentVersion absorbs only the
workflow's "Version not found in deployment" application failure. An absent
parent stays an error on that RPC. The version delete uses the same UUID for
identity and update ID when the caller omitted identity.

Evals 51576169225 passed at 57c019f6 including namespace_rate_limit against
the Go baseline. Creation first queries create-request-id to avoid adding
history on duplicate calls, then checks visibility before starting with an
atomic update. The creation comparison covers invalid names only. A positive
create needs a running per-namespace worker.

CreateWorkerDeploymentVersion targets the deployment workflow, using the v3.1
version string inside CreateWorkerDeploymentVersionArgs and "_create_version_"
plus the request ID for the update. A missing parent is reported with the
same message as DescribeWorkerDeployment. The SDK payload helper takes
prost::Name, which already implies Message.

SetWorkerDeploymentCurrentVersion and SetWorkerDeploymentRampingVersion
can start the deployment only with allow_no_pollers. Check that the
deployment workflow is running before deciding whether to charge the
visibility limit. The SDK sends __unversioned__ with zero percent to unset a
ramp. A positive percentage and empty build ID ramps to unversioned.

Run 51580424216 passed on 23be48d3 with 83 standalone answers including
the version routing and creation errors. Run 51579745063 passed the check
job on 173966dd, prior to the routing changes. Describe version queries
describe-version and then describe-wci. The controller module is
temporalio/temporal-auto-scaled-workers at 782664acf475. Controller query
responses use Go JSON structs under spec.scaling_group_specs. Stats requests
route by the first sorted (queue, type) and must have a reply for every pair.

Worker controller validation first updates the existing instance with
validate-spec. On NotFound (or no version), removals and empty changes are
invalid. New groups require workercontroller.enabled. The pinned controller
starts a 30-second validation workflow on temporal-sys-per-ns-tq and polls
close events for up to 35 seconds. Its scaling group updates are JSON with
snake_case keys. Compare empty, removal, missing version and disabled cases.
The success path on an enabled controller still needs integration coverage.

Workflow rules use namespace metadata, not the cached registry. Read the
notification version before the namespace, then write config_version + 1.
At capacity Go evicts at most one rule with the earliest expiration strictly
before now. TriggerWorkflowRule is unconditionally unsupported in the pin.
The other four methods default to disabled. Go records force_scan and the
request ID only in its wide event, which the Rust namespace handler lacks.
The swap comparison checks the default gate. Enabled CRUD still needs an
integration fixture. ListArchivedWorkflowExecutions needs the archiver.

Frontend swap 51581884291 passed on 8920aca6 (90 standalone answers).
Operator.ListClusters shares the Admin database page reader and its default
of 100 entries. Map cluster_address to address. Archived workflow listing
now checks page size and both archival gates before namespace state. It
returns Unimplemented for enabled archives until a visibility archiver exists.

Run 51582807210 caught a full-page token mismatch. The pinned PostgreSQL,
MySQL and SQLite cluster queries select data, data_encoding and version but
omit cluster_name. Admin and Operator therefore emit a gob empty string on
full pages and a request with this token repeats page one. Match that at
the SQL frontend adapter only. Keep the persistence manager's advancing
token for internal users. The comparison follows one token, never loops.

DescribeNamespaceRestore reads the registry by ID before name and looks up
temporal-sys-restore-namespace/{namespaceID}/{restoreID} in temporal-system.
RefreshExecutions heartbeat and RestoreStats memo use Go PascalCase JSON.
Remote host forwarding is pending. Only the stored record is returned there.

History main 322ae5ed merged cleanly in fddd7e73. Run 51583537714 passed
the SQL cluster continuation and restore status comparison on 4b2d529c.
The HTTP gateway derives routes only from public Workflow and Operator
google.api.http options, forwarding through tonic Routes for interception.
The external listener uses the same bind IP and httpPort, with zero disabling
it. TLS listeners are currently skipped to avoid a plaintext downgrade.
The namespace swap checks both DescribeNamespace aliases on port 7243.
Missing HTTP features include payload shorthand, richer query decoding,
status details, streaming, OpenAPI, Nexus and TLS.

Admin GetReplicationMessages delegates shard fanout to the History client
after checking cluster name. SyncWorkflowState validates the execution but
forwards the supplied namespace ID, target cluster ID and archetype verbatim.
Compare empty tokens and absent execution without mutating peer state.

GetNamespaceReplicationMessages reads 100 entries and falls back to the
cluster acknowledgement for last_retrieved_message_id = -1. Use -1 for
last_processed_message_id to avoid advancing it in read comparisons.
GetDLQMessages defaults to 1000, MergeDLQMessages does not. Replication
merges return the input token in this pin, Namespace merges the token of the
next page ([m8-namespace-replication.md](m8-namespace-replication.md)). Never purge or merge valid tasks
as part of a read comparison.

Admin and Operator RemoveRemoteCluster both check references from replicated
namespaces participating on the current host. Operator also requires a cached
cluster and wraps persistence failures as Internal. Admin directly propagates
the storage error. The comparison asks Operator for a nonexistent cluster.

Run 51585138986 reached the Rust standalone Nexus scenario after both HTTP
aliases passed. Returning 404 for a missing Nexus dispatch handler permanently
closed the operation. Until dispatch is wired, return 503 on both Nexus
dispatch routes so History can retry instead. Keep the explicit termination
assertion in the comparison. In-process tonic Routes readiness is infallible.

### Frontend restart cancellation

Actions 51569441020 (Matching drop guard enabled) logged 1,119 missing-host
and 43 closing-connection poll cancellation failures. Control 51572951115
(guard disabled) logged 1,456 and 44 respectively. Both predate e3a3b52d.
The guard belongs to Matching and cancels its local request on disconnect.
It can mask delayed delivery to abandoned pollers, but does not fix the frontend
race. Keep it enabled. The frontend starts CancelOutstandingPoll from Guard
drop when tonic drops the handler. Before e3a3b52d shared shutdown could
remove membership and close clients before those spawned requests ran.
Track open guards and their cancellation tasks together and drain them
before shared shutdown. Run 51576169225 had zero such warnings.

Run evals with scenario restart_frontend to check the SIGTERM-to-exit log
for each Go and Rust frontend and complete the interrupted workflow.
Do not count failures from a separate Matching outage against this check.

### Integrated Matching and frontend follow-up

Restart run 51593290488 passed 10 iterations in each of eight configurations.
Go p95 was 5113.62 ms and Rust frontend p95 was 5103.22 ms, with no
poll cancellation warnings. The next integration includes 96d0d3cd.

The worker deployment client retries History queries for describe-deployment,
create-request-id and describe-version, starting at 100 ms with a one-minute
expiration bounded by the RPC deadline. Internal and namespace handover errors
are terminal. The controller describe-wci is a separate query. Charge the
namespace read budget once. Populated deployments and enabled controllers
still need live coverage.

The namespace_rate_limit comparison now checks that Operator reads remain
available while namespace replication writes are throttled and that rejected
aliases are absent. HTTP namespace swaps check a typed NamespaceNotFoundFailure
alongside the successful aliases. Unknown Any types are skipped in the gateway.
Other remaining gaps include HTTP shorthand, TLS, Nexus, OpenAPI, remote
namespace restore and replication streams.

Run 51597880163 verified Rust deployment creation and Go replay including
the conflict token and typed HTTP error. In 51598608624 both the version
and parent state matched, but replay caused the deployment to continue as
new, changing Admin visibility from four executions to five. Use a separate
deployment namespace so exact Admin list and count comparisons remain valid.

Run 51599330980 passed the populated deployment and version replay with the
isolated namespace. Run 51601482619 also started workflows with shorthand
HTTP inputs on both frontends, read the input via gRPC, and compared JSON
and protobuf JSON completion results with matching Content-Type. The
gateway converts JSON Payloads in ordinary and repeated message fields.
Map entries, individual Payloads, non-JSON codecs and mixed codec lists
still need dedicated parity checks.

DescribeNamespaceRestore forwards by namespace ID using the remote frontend
connection. Presence of temporal-namespace-restore-forwarded suppresses
another hop. Failure falls back to the persisted record.

### Global namespace and restore interoperability

The follow-up branch wip/m5-global-restore combines the unchanged M5
candidate 1f79374f with 20650370. At that revision startup permitted
global namespace replication with the legacy queue and noop DC redirection.
CHASM/shadow namespace transmission and cross-cluster request redirection
lacked production adapters. The original tests used Go
History, Matching and Worker, including the namespace replication consumer,
and Go Operator for the initial cluster connections. That revision lacked
AddOrUpdateRemoteCluster or bidirectional workflow replication streams here.

Run namespace-smoke.yml with global_restore=true. The extra step uses two
separate PostgreSQL database pairs and two sets of membership and RPC ports.
The Go standby needs the master in its initial static cluster map even
before connecting the clusters through AddOrUpdateRemoteCluster. Without it
Go panics at startup (51613286382). Use a short cluster metadata refresh
interval and allow the namespace state and version to converge before
starting a restore. No SQL fixture writes are needed.

* 51614363501 confirmed restore progress from both Go and Rust on the host
  and the standby, then delivery of a Rust namespace update to the standby.
* 51615191841 added the second restore initiated by Rust. A Go system worker
  closes it via Rust Admin.CloseNamespaceRestore. Require a new job run ID
  and the same completed response on both Go frontends after swapping back.
* 51616010385 repeated the swaps with one completed workflow. Both restore
  jobs reported one execution processed out of one. Both frontend languages
  promoted a local namespace and replicated failover versions 1, 2 and 11
  with matching history lengths on both sides.

In the write path read the notification version before the namespace.
Only a configuration change increments ConfigVersion. A promotion or
active-cluster update advances FailoverVersion and records the notification
version. Retain the ten most recent failover transitions. A retry can
republish an unchanged restore record without a second mutation. Restore
workflows run on default-worker-tq in temporal-system and take NamespaceID,
RestoreID and RestoreVersion in one JSON payload. A remote status check
must return the run ID because the persisted record alone cannot supply it.

Coverage still needed includes interrupted restores, in-flight heartbeat
and ETA comparisons, peer outages during convergence, and dynamic transport
changes. Startup support for the legacy queue does not establish parity
for all multi-cluster operations.

Run 51617187602 at 95c7b812 also matched all three rejection statuses
including details and confirmed the job was unchanged after a restore
on the standby, a stale close, and an invalid close state. CI 51614466339
passed at b5e2bfba with the same Rust tree. All later changes were to
the live comparison and these notes.

### Restore with interchangeable History and Matching

Branch wip/m5-restore-peers integrates c1b0bf9e with f85d3a81. Dispatch
namespace-smoke.yml with global_restore=true. RESTORE_RUST_PEERS selects
go, history, matching or both for the two clusters together. Go Worker
consumes the namespace queue in every case. Go Operator connects the peers.
The first matrix (51621610709 at b006ac72) passed both restore cycles,
the rejection and status comparisons and failover in all four cases.

A completed restore can count a missing workflow as processed. Check the
standby directly with xdc-redirection disabled before inferring workflow
replication. In 51623266104 the Go baseline wrote before the first sender
started. Both Go History cases missed the workflow. In Go StreamSender,
catchupBeginWatermark defaults to the current queue end for a new reader.
Require an acknowledgement on every shard before writing. After swapping
frontends require fresh acknowledgements again to exercise SyncReplicationState
as well as delivery of the five events. The fixture shortens empty stream
heartbeats to five seconds.

Rust Frontend uses the shared remote client for redirection. The Admin
stream forwards shard IDs and bridges the two message types. On unavailable
or lost ownership a two-second DescribeHistoryHost probe refreshes routing.
Rust History still lacks the workflow stream consumer. Its cases check
namespace convergence, start forwarding, active execution and restore
without claiming standby workflow replication. Other gaps include CHASM
namespace transport, Rust Operator cluster setup and restore refresh
admission against the History scheduler quota.

Run 51624498455 at 4efd1637 passed all four cases with a sender startup
barrier. Both Go and Rust Frontends returned FailedPrecondition and the
expected NamespaceNotActiveFailure namespace, current cluster and active
cluster on opt-out. Both Go History cases returned identical five-event
histories from standby before and after the swap.

Run 51625211011 found two fixture hazards. PostgreSQL could run out of
connections during replacement. Bound each process to six primary and
three visibility connections. An idle shard can retain the timestamp
from its first acknowledgement, so compare against the launch epoch
of the active Frontend, not the later time of the first status query.

Run 51626409007 at d3093d3b passed all four combinations. Both Go History
cases confirmed fresh acknowledgements for all four shards via direct
History GetReplicationStatus before both writes, plus identical five-event
standby histories. The Rust code matches 93755746, which passed the check
job of 51624852736.

### Worker integration and failover routing

CI 51624852736 passed before the Worker merge. The follow-up
wip/m5-restore-worker merged aeb05f86 at ad14473a. All four restore
cases passed in 51627902943. Worker compatibility 51627948730 passed
on retry after a stream cancellation during the Go schedule takeover.
The restore matrix continues to use Go Worker for namespace replication.

On wip/m5-failover-routing the ownership probe signals a nonexistent
execution with forwarding disabled. Expect typed NamespaceNotActive on
the former owner and NotFound on the new owner. In 51628295503 Rust
History returned NotFound on both. Go signal and cancellation check
GetActiveNamespace before resolving the execution. Preserve this order
and still check ownership on the loaded lease.

After the probe, start through the former owner and poll, complete and
read from the new one. Assert versions 2 and 11 on all five events.
HTTP must follow the current owner too. A fixed 7243 accidentally tests
standby replication when 8243 is active. A Matching poll that starts
before its namespace cache catches up can be query-only and expire
empty. Repoll within the same deadline and keep all task assertions.

Actions 51632167692 at 61d1b263 passed all four configurations with
the ownership probes, both failover directions, five versioned events
per workflow and HTTP reads on the current owner, in addition to the
restore and stream checks above.

Full CI passed at ad14473a in 51627923741 and at 6e49be0b in 51629743608.
The latter has the same Rust code as the final four-way namespace run.
Only the comparison harness and these notes changed afterward.

### Incoming Nexus HTTP

Branch wip/m5-nexus-http starts at c5fa2467. Run namespace-smoke.yml on
the branch. Go Frontend prepares real operations with Go History and
captures the Temporal-Callback-Token. Rust Frontend takes over the same
databases. The control branch wip/m5-nexus-control stops before takeover.
Control 51658589947 verified both callback errors and the worker protocol.

Dispatch prefixes are /namespaces/{namespace}/task-queues/{queue}/nexus-services/
and /nexus/endpoints/{id}/services/. Split before unescaping so a queue
containing a slash stays one parameter. Resolve worker endpoints only.
The HTTP path shares Frontend authorization, namespace checks, concurrency
and quota budgets. Preserve the client-facing Nexus failure envelope.
Worker failures use Temporal-Nexus-Failure-Source and may carry Temporal
failure details. An async success emits token before state. Synchronous
success returns content bytes and headers from the shared payload codec.

Completion paths are /nexus/callback and /namespaces/{namespace}/nexus/callback.
The HSM token identifies the namespace even when the path omits it.
Reject a mismatched namespace before processing the outcome. A completed
operation's duplicate must expose the NotFound message from History,
including the stale state-machine path. The frontend must not invent that
path. In 51659795693 the Go and Rust status codes agreed, but a generic
History message broke parity. M1 addressed the message in 3184f1be.

Use wip/m5-nexus-integration with nexus_history=true to replace History
and Frontend together. A serving health check can precede membership
bootstrap. In 51659061919 dispatch failed with no History hosts. Probe
a read of the pending run before the first completion. Do not automatically
retry the write, since that could mask incorrect duplicate handling.

An unrelated standalone describe can observe Go History's approximate
CHASM state size changing after termination. In 51659786716 the same
run reported 700 and then 724 bytes. Waiting for visibility did not fix
this in 51661532646, and 51661724541 saw 694 then 717. At each read,
require a positive size and compare the entire successful response with
the live NexusOperationService on History. Only after that check, clear
the estimate for the comparison across the swap. Preserve the long poll
token, all stable fields and exact gRPC errors.

Go control 51661028790 exercised typed protobuf and unknown content,
worker retry overrides and failed and canceled HTTP 424 outcomes. Both
frontends agreed on the dispatch cases in 51661724541 before the separate
size assertion failed. Run 51660546300 on 6e07277f verified success,
failure, cancellation and duplicate callbacks with Rust History. Go still
schedules the initial operation. Rust History does not yet handle the
ScheduleNexusOperation workflow command on this base.

The HTTP fixture covers HSM completion. CHASM completion, forwarding to
another active cluster, TLS and exhaustive request timeout, link and
failure negotiation tests remain open. Use M4's official_sdk scenario
for Rust application interop on the existing gRPC listener. The Nexus
HTTP probes are raw protocol comparisons and require no SDK changes.

Actions 51662509325 passed on dda055b9 with both live History checks,
all ten dispatch cases, callback outcomes and the Go → Rust → Go swap.
Actions 51662568894 passed on 7fb15879 with M1 c06edbb7 and Rust History
taking over pending callbacks. The Rust code on dda055b9 is identical
to fb991cad, which passed the check job of 51662366066.

Official Rust SDK 1.4.0 passed with the Nexus Frontend changes on
wip/m5-nexus-sdk at 546f64a3 in 51662621709. This combines dda055b9
with M4 3d10e1f8. Only Frontend changed between the two runs on the
existing gRPC address. Duplicate start preserved the run ID, missing
query returned NotFound, query returned 3, result was 7 and replay
passed. M4 also passed 51662461112 independently. No server correction
was indicated by these cases. This does not test Nexus over the SDK.

### Workflow CHASM callbacks

On wip/m5-chasm-joint, dispatch namespace-smoke.yml with nexus_chasm=true
to require a component reference in every Go-issued token. Add
nexus_history=true to transfer pending operations to Rust History too.
The HTTP receiver unwraps the operation failure and coerces canceled
failures to CanceledFailureInfo. Absent start and close times stay unset
on the CHASM RPC. The HSM RPC retains its existing timestamp semantics.

CHASM duplicates carry the workflow ID in the 404 response. Compare
each ID to its own fixture before comparing all remaining response bytes.
Go History passed 51666980473 on 75c838b5. Rust History originally
returned "component not found" in 51666568174. With M1 176e76c6 the
joint takeover passed 51667408069 on a81e046e. This covers workflow
components, not standalone operations or conversion after a migration
between HSM and CHASM while an operation is pending.

### Combined HistoryV2 and CHASM HTTP verification

The HTTP integration at d9066e7c is based on M1's 48353f37. Use
namespace-smoke.yml with nexus_history=true. The harness issues paired
Go callbacks before takeover, retains their original header tokens,
and compares both scoped and unscoped endpoints. Workflow duplicates
return 404. Standalone duplicates return HTTP 400 with "bad request"
because the underlying RPC returns FailedPrecondition. Require the
original success, failure or cancellation to remain after a Go History
restart. Read workflow events and standalone outcomes, including the
exact standalone run ID and the current execution.

| Candidate Frontend | Candidate History | HSM workflows | CHASM workflows |
| --- | --- | --- | --- |
| Rust | Go | 51676500344 | 51676500334 |
| Rust | Rust | 51676500378 | 51676500428 |
| Go | Rust | 51677264520 | 51677264544 |

All six runs passed. Each uses Go/Go as its control and also tests
standalone roots. For CHASM workflow tokens set nexus_chasm=true.
Use keep_go_history=true to replace only Frontend, or keep_go_frontend=true
to replace only History. The last row uses the harness-only change at
7b822d9b. All rows have identical Rust code. Setup requires Go scheduling.

### Cross-cluster Nexus HTTP

The joint base 68c4b787 combines Worker eee4d7a0, HTTP 2f91195a, M1
History completion c06edbb7 and the official SDK example 3d10e1f8. Keep
the Worker's unconditional futures dependency and include temporalio-workflow
in the sdk feature. Actions 51665602901 passed the Frontend swap,
51665606809 passed the History takeover, and 51665614517 passed the
direct completion baseline and all seven candidate combinations.

Dispatch namespace-smoke.yml with global_restore=true on the forwarding
branch. Send requests to the previous owner after failover versions 2 and
11 and poll the new owner. Endpoints are local to a cluster. By default
the receiver resolves the worker target and forwards by namespace and
queue, preserving an escaped slash in the queue. The endpoint forwarding
flag instead preserves the endpoint URL. With xdc-redirection=false an
inactive cluster returns 503. Resolve the destination only from cluster
metadata and disable HTTP redirects. Do not use plaintext for peers
configured for remote TLS. See the authenticated forwarding results below.

Sending a Vec through Axum added application/octet-stream to empty 202
cancellation responses in 51666050000 and 200 completions in 51666519144.
Use an explicit Body and copy the upstream headers. The Go baseline also
occasionally returned NamespaceNotActive on failback after both History
servers had converged. Probe forwarding through the previous Frontend
with a missing execution before starting the workflow.

The callback comparison uses a dedicated replicated namespace so the
restore job's exact visibility counts stay unchanged. Only configurations
with Go History can schedule the initial workflow operation on this base.
Compare terminal histories on the active cluster after posting to standby.

Actions 51667605945 on d306ed8b passed all four combinations of Go and
Rust History and Matching. All compared 11 HTTP responses per direction.
With Go History, both Matching configurations also matched all 12 standby
callback responses and terminal histories. The earlier 51666914349
passed three configurations and failed in the Go baseline before the
Frontend probe was added.

The separate joint candidate 36627a23 merges 68c4b787 with M3's
7d42dd1b on eee4d7a0. On that exact head, official SDK 51667731255,
HTTP 51667731089, joint takeover 51667730358, direct completion
51667731413 and Worker compatibility 51667731349 passed. The SDK
reported the same AlreadyStarted run ID and NotFound behavior, query
value 3, result 7 and successful replay. The forwarding and CHASM
follow-ups remain separate from this candidate.

Full CI 51667730817 passed on 36627a23, including 154 paired
Go/candidate rows in job 159718021546. The general matrix keeps Worker
on Go. The separate Worker workflow above covers the SDK migration.
Forwarding CI 51667611320 passed on d306ed8b.

### Authenticated Nexus forwarding

Integration e7cda2a3 includes M1 delivery a80f8b3e and the earlier
forwarding changes. With global_restore=true, add nexus_tls=true to run
the four authenticated configurations. Actions 51690355479 passed all
four. The Actions runner issues a temporary CA, distinct server and client
certificates and a second server certificate for the wrong DNS name.
No certificate files are part of the repository or uploaded logs.

Only the cluster HTTP addresses point at the fixture gateways. They
require a verified client identity and the expected SNI. The active
gateway requires HTTP/2 and the standby gateway HTTP/1.1. Rust uses
the remote cluster TLS provider for trust and client certificates.
Keep the metadata address as the TCP destination even when the TLS
configuration overrides the name. Never retry a failed handshake over
plaintext. In 51689488802 both clients rejected a trusted certificate
with a mismatched name, but Rust included handler metadata in the 500.
Go returns only {"message":"internal server error"}. Check the response
and confirm that no HTTP call reached the gateway.

The earlier signal probe alone missed stale Frontend ownership on
failback in 51687124273. With redirection disabled send a truncated
protobuf to both HTTP listeners before starting a workflow. The inactive
cluster returns 503 before decoding and the active cluster returns 400.
This avoids publishing work while probing ownership.

The transport currently opens a fresh TLS connection per request.
The test covers outbound peer TLS through terminating proxies. It
does not enable a local HTTPS listener or measure connection reuse.

Verification at e7cda2a3 also passed all ten plaintext peer and
replication configurations (51690355952), joint HTTP takeover
(51690355779), standalone delivery (51690355777), official SDK
(51690356583) and full CI (51690240484). These changes are separate
from the HTTP completion candidate 67bb2ad9, whose exact-head SDK
and CI results are 51681666242 and 51681666411.

### Forwarding on controlled handoffs and replication continuation

Candidate f54eea8d on wip/m5-forward-handoffs merges the forwarding work
with cd1b3d89. M6's combined base contains Worker drainage d4ba712e,
controlled handoffs 02e681b4 and linked replication d0c0ead5. It excludes
the later provisioning controller and retry/cron branches.

Actions 51703098277 passed all 15 global_restore configurations. Eight
swap Frontend and compare HTTP dispatch in both directions. The other
seven exercise two History fork and five continuation topologies without
a Frontend swap. Keep the reverse receiver's open-run setup after the
first promotion. Skipping that iteration would bypass successor replay.
Actions 51703098385 passed the eight Frontend swaps with nexus_tls=true,
including mutual authentication, HTTP/2, HTTP/1.1 and rejection of the
wrong server identity. The standalone delivery paths use separate
fixtures. Forwarded workflow callbacks still require Go History to
schedule the original operations.

Test invalid certificates before the first valid dispatch to a peer.
In 51702135704 closing an existing pooled Go HTTP/2 connection returned
500 without a fresh handshake. Require an actual wrong certificate to
be presented and zero HTTP requests to reach that peer during rejection.
A separate receiver job on that first attempt stopped on a canceled
workflow poll. The new 15 and 8 case runs passed without reruns or
relaxed status checks. Official SDK 51703098258 matched the duplicate
run ID, NotFound, query 3, result 7 and replay using unchanged endpoints.

At f54eea8d, Worker compatibility 51703098270 passed the controller
takeover, live schedule handoff and payload comparisons. CI 51703098186
passed with 176 successful scenario runs in job 159832060215 including
the Go baseline. The general service matrix uses Go Worker. The dedicated
Worker checks exercise the Rust SDK paths. These results cover outbound
TLS using test gateways, not a local HTTPS listener or connection pooling.

### Native HTTPS and pooled Nexus forwarding

The Frontend HTTP port serves TLS when frontend server credentials are
configured. The gRPC and HTTP listeners share certificate resolvers and
per-host client authentication policies. HTTP advertises h2 and HTTP/1.1
on its own cloned configs. A verified peer certificate travels through
request extensions for protobuf routes and directly into Nexus admission.
Plaintext still uses the existing Axum listener when TLS is absent.

Forwarding pools are keyed by owner and replaced when the advertised
HTTP authority changes. The verification name controls SNI only. Keep
the cluster metadata destination and preserve the remote trust roots
and client certificate resolver. Idle connections expire after 90s.
A live connection keeps its original handshake identity until closed.

Dispatch namespace-smoke with global_restore and nexus_tls. The go matrix
entry also launches the production Frontends sequentially on the same
database and port after the plaintext swap. The gateway probes count
distinct TCP peers separately for each implementation and direction.

Actions 51710605947 passed all eight TLS jobs on 10fea72a. In job
159853652642 both production listeners returned the same temporal-system
namespace ID and reused connections over HTTP/1.1 and HTTP/2. Both clients
rejected a wrong server name. Both listeners required a client certificate
and rejected a trusted certificate restricted to server authentication.
For that last case Go sent the TLS alert "bad certificate" and rustls sent
"unsupported certificate". The probe requires a TLS rejection and records
the alert. Protocol versions were observed in the native logs. The remote
gateways additionally enforce the negotiated protocol and one connection
per ten dispatches in each direction. Rotation during an established
connection and idle expiry were not exercised.

Full CI 51710583817 passed on the same commit, including the Go baseline
and combined service swaps in job 159855742078. The dedicated Worker
compatibility workflow on main is independent of these results.

### Idle expiry and live mTLS rotation

At c89f0c8a Actions 51716499651 passed all eight global_restore jobs
with nexus_tls enabled. The runner creates two independent temporary
CAs with distinct subjects and issues both server and client identities
under each. Only test files under RUNNER_TEMP are switched. The live
symlink changes via rename and refreshInterval is 500ms. Do not upload
the certificate directories with diagnostic artifacts.

In the go job 159872727155 the production Go and Rust listeners each
accepted a fresh connection using the replacement server certificate
and client CA while the established session remained usable. Reopening
with the old roots failed with UnknownAuthority. With new roots, forcing
the old client certificate still produced a remote TLS rejection.
Forcing presentation matters because a client may otherwise silently
omit its certificate when the server's advertised issuers change.

The go job exercises HTTP/2 forwarding to active. The both job
159872727305 exercises HTTP/1.1 to standby. Each runs first with Go
Frontend and then Rust. The gateway trusts both client issuers and
reports the peer address and authenticated client serial for a dedicated
probe. Both implementations kept the connection and original serial
after 3s, then changed peer and presented the replacement serial after
96s idle without closing gateway connections. No production fix was
needed for these comparisons.

This brackets the configured 90s idle timeout. It does not measure
precise socket retirement time. The forwarding gateway server CA stays
fixed. The trust change is on the native listener and its probe client.
The tests do not establish live replacement of outbound remote server
trust roots, forced session revocation, or recovery from partial writes.

Full CI 51716451356 passed at c89f0c8a, including the Go comparison
matrix in job 159878039011. This follow-up stays separate from the
Worker recovery integration.

### Separate callback and TLS rejection evidence

On bd19278b, run 51786059283 exposed two different fixture failures.
Matching job 160096343624 returned the expected 500 body to the Rust
v11 probe but presented zero wrong certificates and received no HTTP
requests. Earlier Rust callbacks had populated the standby HTTP/2 pool.
Closing connections immediately before the probe can race pool cleanup.
On d97a7f48 from cdbbe95a both Frontends now complete both wrong-name
probes before their forwarded callbacks. The probe no longer closes
connections. Require a fresh invalid certificate, the exact JSON 500
body and zero HTTP requests, counting all requests before routing.

The separate native Go failure in job 160096343651 was a client write
reset. In artifact 17849458535 native-https-GO_SERVER.log at 12:53:10,
peer 127.0.0.1:53302 failed client verification with an unknown authority.
The reset alone cannot prove rejection. A TLS 1.3 client may start
writing HTTP data before the server finishes verifying the client.

5af354db includes d97a7f48 and changes the native test. Force the old
certificate and read the remote unknown-CA alert before writing any HTTP
data. A reset, EOF, timeout or another alert fails. The Go listener only
advertises h2, so also check HTTP/1.1 without requiring ALPN negotiation.
Actions 51788548625 (namespace-smoke.yml with nexus_tls alone) passed on
Go and Rust for both protocols. Each kept the original session, accepted
new identities, rejected stale trust and client credentials, and opened
a fresh successful replacement connection after the rejected client.

On d97a7f48, 51787835055 passed 8/8 and 51787835113 passed 7/8.
Both matching jobs (160102013040 and 160102012769) saw four wrong
certificates each, exact 500 responses, no HTTP delivery, and 12 matching
callback responses with terminal histories. The one failure in the
earlier fixture was the separate native Go write reset on port 49506
in job 160102012857. It occurred before the forwarding comparison.

Final combined 5af354dbff6b9329c58d793f5891dcd1c366a146 includes
the cdbbe95a scanner guard. Full mTLS 51791165386 passed 8/8 on the
first attempt. Matching job 160112630792 presented one invalid certificate
and received zero requests on each of four exact 500 probes before the
12 matching callback responses. Job 160112630537 observed four remote
unknown-CA alerts across both implementations and protocols, and both
HTTP/2 forwarding clients reconnected with new identities after 96s idle.
