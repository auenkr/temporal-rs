# Public Frontend RPC inventory

Actions 51992839855 at `599b071fbc9cda716de7c86bc993bea30ca40d73` passed the default 22 scenarios, with 44 before/after ownership checks per side. The traced Go client recorded 1116 Go and 1129 Rust calls. Only Frontend changed. History, Matching and Worker stayed Go. Each side used a fresh PostgreSQL pair.

The linked Go descriptors declare 123 Workflow, 15 Operator and 52 Admin methods including the Admin replication stream. Paired evidence requires the same selector, scenario, fully qualified method and allowed final status at 127.0.0.1 port 7233. OK is reported separately. The temporary gRPC client overlay records no payloads. Process checks verify executable, arguments and socket ownership. Removing one observed name and duplicating another, or changing the scenario window, fails to reproduce the set. HTTP, internal listeners, independent clients and remote cluster suites stay separate. Equal statuses alone do not establish equivalent side effects.

## History cancellation and deadlines

These focused GetWorkflowExecutionHistory checks do not add methods to
the inventory. The public caller used an explicit run ID. The loopback
tests used real gRPC with isolated handlers and controlled delays.

| Condition | Client-visible outcome | Downstream evidence |
| --- | --- | --- |
| [Reads disabled, mocked errors](disabled-archive-routing.md), 52538343239 | Both handlers returned the live result in 24 cases each. | Go probed 12 times without skip. Rust skipped the probe. |
| [Reads disabled, caller deadline](disabled-archive-deadline.md), 52539906820 | At 500 ms without skip only Go timed out. Both skip and 5 s controls passed. | A 1,200 ms state probe consumed Go's budget. Keep Rust's short circuit. |
| [Reads enabled, explicit cancellation](enabled-archive-cancellation.md), 52541142438 | Both callers received Canceled. | Go attempted live History on the canceled context. Rust dropped its pending probe. |
| [Separate History receiver](archival-cancellation-delivery.md), 52543278857 | Both callers received Canceled. Both positive controls returned live history. | Both receivers stopped the probe. Neither received a follow-up live request for the canceled call. |

Successful response parity does not imply equal deadline behavior.
The extra Go attempt did not produce a remote handler invocation in
the measured schedule. These checks exclude cancellation during storage
I/O and production retry and routing layers.

[Admin multi-host health](frontend-admin-health.md) matched all 12 decisions.
Host ordering differed in all 11 nonempty responses. Compare by address.

## Default scenario gaps

31 of 190 had paired OK. The report-only run does not satisfy the strict coverage gate.

- WorkflowService Paired 27/123 missing CountActivityExecutions CountNexusOperationExecutions CountSchedules CountWorkers CreateSchedule CreateWorkerDeployment CreateWorkerDeploymentVersion CreateWorkflowRule DeleteActivityExecution DeleteNexusOperationExecution DeleteSchedule DeleteWorkerDeployment DeleteWorkerDeploymentVersion DeleteWorkflowRule DeprecateNamespace DescribeActivityExecution DescribeDeployment DescribeNexusOperationExecution DescribeSchedule DescribeWorker DescribeWorkerDeployment DescribeWorkerDeploymentVersion DescribeWorkflowRule ExecuteMultiOperation FetchWorkerConfig GetClusterInfo GetCurrentDeployment GetDeploymentReachability GetSearchAttributes GetSystemInfo GetWorkerBuildIdCompatibility GetWorkerTaskReachability GetWorkerVersioningRules GetWorkflowExecutionHistoryReverse ListActivityExecutions ListArchivedWorkflowExecutions ListClosedWorkflowExecutions ListDeployments ListNamespaces ListNexusOperationExecutions ListOpenWorkflowExecutions ListScheduleMatchingTimes ListSchedules ListTaskQueuePartitions ListWorkerDeployments ListWorkers ListWorkflowRules PatchSchedule PauseActivity PauseActivityExecution PauseWorkflowExecution PollActivityExecution PollNexusOperationExecution PollWorkflowExecutionTimeSkipping RecordActivityTaskHeartbeat RecordActivityTaskHeartbeatById RecordWorkerHeartbeat RequestCancelActivityExecution RequestCancelNexusOperationExecution ResetActivity ResetActivityExecution ResetStickyTaskQueue ResetWorkflowExecution RespondActivityTaskCanceled RespondActivityTaskCanceledById RespondActivityTaskCompletedById RespondActivityTaskFailed RespondActivityTaskFailedById RespondNexusTaskCompleted RespondNexusTaskFailed RespondWorkflowTaskFailed ScanWorkflowExecutions SetCurrentDeployment SetWorkerDeploymentCurrentVersion SetWorkerDeploymentManager SetWorkerDeploymentRampingVersion SignalWithStartWorkflowExecution StartActivityExecution StartNexusOperationExecution TerminateActivityExecution TerminateNexusOperationExecution TriggerWorkflowRule UnpauseActivity UnpauseActivityExecution UnpauseWorkflowExecution UpdateActivityExecutionOptions UpdateActivityOptions UpdateSchedule UpdateTaskQueueConfig UpdateWorkerBuildIdCompatibility UpdateWorkerConfig UpdateWorkerDeploymentVersionComputeConfig UpdateWorkerDeploymentVersionMetadata UpdateWorkerVersioningRules UpdateWorkflowExecutionOptions ValidateWorkerDeploymentVersionComputeConfig
- OperatorService Paired 3/15 missing AddOrUpdateRemoteCluster CreateNexusEndpoint DeleteNamespace DeleteNexusEndpoint DescribeNamespaceRestore GetNexusEndpoint ListClusters ListNexusEndpoints RemoveRemoteCluster RestoreNamespace SoftDeleteNamespace UpdateNexusEndpoint
- AdminService Paired 1/52 missing AddOrUpdateRemoteCluster AddSearchAttributes AddTasks ApplyNamespaceMutation ApplyRemoteClusterNamespaceRepair CancelDLQJob CloseNamespaceRestore CloseShard CountExecutions DeepHealthCheck DeleteWorkflowExecution DescribeDLQJob DescribeHistoryHost DescribeMutableState DescribeTaskQueuePartition ForceUnloadTaskQueuePartition GenerateLastHistoryReplicationTasks GetDLQMessages GetDLQReplicationMessages GetDLQTasks GetNamespace GetNamespaceReplicationMessages GetRemoteClusterNamespace GetReplicationMessages GetSearchAttributes GetShard GetTaskQueueTasks GetTaskQueueUserData GetWorkflowExecutionRawHistory GetWorkflowExecutionRawHistoryV2 ImportWorkflowExecution ListClusterMembers ListClusters ListExecutions ListHistoryTasks ListQueues MergeDLQMessages MergeDLQTasks MigrateSchedule PurgeDLQMessages PurgeDLQTasks ReapplyEvents RebuildMutableState RefreshWorkflowTasks RemoveRemoteCluster RemoveSearchAttributes RemoveTask ResendReplicationTasks StartAdminBatchOperation StreamWorkflowReplicationMessages SyncWorkflowState

## First integration

`e3bbc822d1ebb93df2ef5e29c13654aa2c8d1f46` added start, updates and reporting. Actions 51995378644 passed the scenario comparisons and negative controls. The strict step failed with 52/190 paired, 50/190 paired OK. Separate reporting 51995378353, bootstrap 51995418329 and remote namespace 51996039664 passed. Those remote calls do not enter the public inventory.

## Integration boundaries

The standard trace builds the pinned Go server without fault injection. The standalone Evals frontend_start selector also runs frontend_start_lost with a special Go build. The public trace explicitly sets EVALS_UNMODIFIED_GO=1 to select the ordinary start fixture. Run SDK handoff and internal Frontend as independent jobs. Keep their evidence out of the public descriptor gate. Each public selector gets its own database pair and report. Operator lifecycle needs matrix.yaml followed by operator-lifecycle.yaml. Deployment rollout and reporting need frontend-reporting.yaml.

## Partial evidence on f3f5408b2

Actions 51999150935 stopped at the initial Go Operator fixture guard because the generic database names did not match the deletion allowlist. The standalone SDK and internal jobs passed. Recovery 52001738763 checked the original revision and only the eight fully completed pairs. This excludes Operator lifecycle, activity and batch. Bootstrap 51999199644, remote 51999756689 and fault injection 51999202150 passed independently. The next integration retains the guard and preflights the exact operator_go, operator_go_visibility, operator_rust and operator_rust_visibility database names before builds.

- WorkflowService Paired 59/123 missing CountActivityExecutions CountSchedules CreateWorkflowRule DeleteActivityExecution DeleteWorkerDeployment DeleteWorkerDeploymentVersion DeleteWorkflowRule DeprecateNamespace DescribeActivityExecution DescribeDeployment DescribeWorkflowRule FetchWorkerConfig GetClusterInfo GetCurrentDeployment GetDeploymentReachability GetSearchAttributes GetSystemInfo GetWorkflowExecutionHistoryReverse ListActivityExecutions ListClosedWorkflowExecutions ListDeployments ListNamespaces ListOpenWorkflowExecutions ListSchedules ListTaskQueuePartitions ListWorkflowRules PauseActivity PauseActivityExecution PauseWorkflowExecution PollActivityExecution PollWorkflowExecutionTimeSkipping RecordActivityTaskHeartbeat RecordActivityTaskHeartbeatById RequestCancelActivityExecution ResetActivity ResetActivityExecution ResetStickyTaskQueue ResetWorkflowExecution RespondActivityTaskCanceled RespondActivityTaskCanceledById RespondActivityTaskCompletedById RespondActivityTaskFailed RespondActivityTaskFailedById RespondNexusTaskCompleted RespondNexusTaskFailed RespondWorkflowTaskFailed ScanWorkflowExecutions SetCurrentDeployment SetWorkerDeploymentManager StartActivityExecution TerminateActivityExecution TriggerWorkflowRule UnpauseActivity UnpauseActivityExecution UnpauseWorkflowExecution UpdateActivityExecutionOptions UpdateActivityOptions UpdateSchedule UpdateTaskQueueConfig UpdateWorkerConfig UpdateWorkerDeploymentVersionComputeConfig UpdateWorkerDeploymentVersionMetadata UpdateWorkflowExecutionOptions ValidateWorkerDeploymentVersionComputeConfig
- WorkflowService Error-only 0
- WorkflowService Paired Unimplemented only 0
- OperatorService Paired 8/15 missing AddOrUpdateRemoteCluster DeleteNamespace DescribeNamespaceRestore ListClusters RemoveRemoteCluster RestoreNamespace SoftDeleteNamespace
- OperatorService Error-only 0
- OperatorService Paired Unimplemented only 0
- AdminService Paired 1/52 missing AddOrUpdateRemoteCluster AddSearchAttributes AddTasks ApplyNamespaceMutation ApplyRemoteClusterNamespaceRepair CancelDLQJob CloseNamespaceRestore CloseShard CountExecutions DeepHealthCheck DeleteWorkflowExecution DescribeDLQJob DescribeHistoryHost DescribeMutableState DescribeTaskQueuePartition ForceUnloadTaskQueuePartition GenerateLastHistoryReplicationTasks GetDLQMessages GetDLQReplicationMessages GetDLQTasks GetNamespace GetNamespaceReplicationMessages GetRemoteClusterNamespace GetReplicationMessages GetSearchAttributes GetShard GetTaskQueueTasks GetTaskQueueUserData GetWorkflowExecutionRawHistory GetWorkflowExecutionRawHistoryV2 ImportWorkflowExecution ListClusterMembers ListClusters ListExecutions ListHistoryTasks ListQueues MergeDLQMessages MergeDLQTasks MigrateSchedule PurgeDLQMessages PurgeDLQTasks ReapplyEvents RebuildMutableState RefreshWorkflowTasks RemoveRemoteCluster RemoveSearchAttributes RemoveTask ResendReplicationTasks StartAdminBatchOperation StreamWorkflowReplicationMessages SyncWorkflowState
- AdminService Error-only 0
- AdminService Paired Unimplemented only 0

## Complete suite before adding pause, execution and Nexus response probes

At `c65bc7f4396c809202685b136fb577d1220ff5d6`, Actions 52001616347 completed all pairs, negative controls, internal and SDK acceptance. The strict inventory failed at 111/190 eligible, 110 OK. UpdateWorkerConfig matched InvalidArgument on missing config and Unimplemented on valid input. Separate remote Admin 52001614555 covered 50/52 including malformed stream, 28 OK. Bootstrap 52002418049 and S3 52001616405 passed separately. Do not add topology counts.

- WorkflowService Paired 98/123 missing CreateWorkflowRule DeleteWorkflowRule DescribeDeployment DescribeWorkflowRule FetchWorkerConfig GetClusterInfo GetCurrentDeployment GetDeploymentReachability GetSearchAttributes GetWorkflowExecutionHistoryReverse ListClosedWorkflowExecutions ListDeployments ListOpenWorkflowExecutions ListWorkflowRules PauseWorkflowExecution PollWorkflowExecutionTimeSkipping ResetWorkflowExecution RespondNexusTaskCompleted RespondNexusTaskFailed RespondWorkflowTaskFailed ScanWorkflowExecutions SetCurrentDeployment TriggerWorkflowRule UnpauseWorkflowExecution UpdateWorkflowExecutionOptions
- WorkflowService Error-only 1 UpdateWorkerConfig
- WorkflowService Paired Unimplemented only 6 DescribeDeployment FetchWorkerConfig GetCurrentDeployment GetDeploymentReachability ListDeployments SetCurrentDeployment
- OperatorService Paired 12/15 missing AddOrUpdateRemoteCluster ListClusters RemoveRemoteCluster
- OperatorService Error-only 0
- OperatorService Paired Unimplemented only 0
- AdminService Paired 1/52 missing AddOrUpdateRemoteCluster AddSearchAttributes AddTasks ApplyNamespaceMutation ApplyRemoteClusterNamespaceRepair CancelDLQJob CloseNamespaceRestore CloseShard CountExecutions DeepHealthCheck DeleteWorkflowExecution DescribeDLQJob DescribeHistoryHost DescribeMutableState DescribeTaskQueuePartition ForceUnloadTaskQueuePartition GenerateLastHistoryReplicationTasks GetDLQMessages GetDLQReplicationMessages GetDLQTasks GetNamespace GetNamespaceReplicationMessages GetRemoteClusterNamespace GetReplicationMessages GetSearchAttributes GetShard GetTaskQueueTasks GetTaskQueueUserData GetWorkflowExecutionRawHistory GetWorkflowExecutionRawHistoryV2 ImportWorkflowExecution ListClusterMembers ListClusters ListExecutions ListHistoryTasks ListQueues MergeDLQMessages MergeDLQTasks MigrateSchedule PurgeDLQMessages PurgeDLQTasks ReapplyEvents RebuildMutableState RefreshWorkflowTasks RemoveRemoteCluster RemoveSearchAttributes RemoveTask ResendReplicationTasks StartAdminBatchOperation StreamWorkflowReplicationMessages SyncWorkflowState
- AdminService Error-only 0
- AdminService Paired Unimplemented only 0

## Same-revision Frontend evidence on December 26, 2026

Actions 52010946047 (driver `77461de95`, artifact `frontend-evidence` 17936865351) validated three source runs on `bf057affc483e855d0f695abaf375171db6033f7`. Each fixture kept Go History, Matching and Worker. `runs.jsonl` identifies source revisions and attempts. `methods.tsv` preserves the full service path, source, scenario and paired status. Only calls paired within the same window contribute. No SDK, HTTP, storage emulator or internal listener observations enter the union.

| Pinned service | Paired OK | Exact Go-limited rejection | Total |
| --- | ---: | ---: | ---: |
| Workflow | 115 | 8 | 123 |
| Operator | 15 | 0 | 15 |
| Admin | 51 | 1 | 52 |
| All | 181 | 9 | 190 |

- Local 52007732611 passed every scenario, listener proof, negative control, SDK and internal job. Its single-cluster strict check remains red. The default `all` selector had 31 OK. The matrix group including `all` had 59 OK. Configured fixtures had 96 eligible and 87 OK. Their deduplicated local union had 136 eligible and 128 OK. Workflow covered 123 with 115 OK, Operator 12 OK and Admin one OK. Eight Workflow namespace validation errors count as eligible in this report. Admin ResendReplicationTasks only returned Unimplemented and is excluded there.
- Remote Admin 52007730592 had 49 OK, ResendReplicationTasks rejected, and two missing cluster mutations. Bootstrap 52008603826 verified those two and the three Operator cluster methods at both 7233 and 8233. None of these five is credited to the local fixture.
- `frontend_config` and dedicated configuration 52007732497 required full typed status comparisons for the nine handlers listed in `frontend-go-limited.md`. Each side matched 27 Unimplemented, 11 InvalidArgument and nine NotFound outcomes. The aggregate requires all other methods to have OK. The strict local gate remains independent.
- Separate checks passed for staged TLS 52009202083, default and filtered Nexus timeouts 52009926674 and 52010415997, S3 52007732519 and GCS 52007732585. The multipart GCS publication uses the documented test overlay. These checks do not establish real cloud IAM behavior.
- Earlier 84dbfc04f run 52004363221 measured default 32 OK, matrix 54 OK, configured 83 eligible and 81 OK, union 118 eligible and 117 OK. Do not combine these observations across revisions. The intermediate 1e7e7c899 bootstrap was cancelled when the next dispatch superseded it. It is excluded.

### Remaining incompatibility

[Prior acknowledgment regression](frontend-dlq-prior-ack.md), run 52544970813,
confirmed a further limit. After purge through 1 and merge through 2,
all nine listings returned only ID 2 although the refill stored 0, 1, 2.
Rust-first merge protects a fresh queue but does not clear an existing
acknowledgment. The passing characterization leaves this issue open.

Follow-up `0dde220eb76682d419e802d77dcbf6d34fe1f600` integrated 338c94ef6 and passed 52009389016 separately. All-Go merge and purge can hide recycled SQL IDs 0 and 1 on refill. Go-first merge and either purge reproduce the hidden rows across readers. Rust-first merge preserves all three IDs. This is an unresolved merge difference alongside the shared Go baseline limitation. See `m5-frontend-admin-dlq.md` and the read-only `evals/scripts/namespace-dlq-visibility.sql`. A matching RPC status cannot certify persisted state equivalence.

To repeat the aggregate, supply the local inventory, remote Admin and bootstrap run IDs separated by `/` to `frontend-aggregate.yml` or push its driver to `wip/m5-aggregate/<local>/<remote>/<bootstrap>`. Use a driver with the same proof checks as the source revision. The expanded all-Go control adds windows absent from the frozen sources.
