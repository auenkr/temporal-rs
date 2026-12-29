# Matching substitution checklist at `150e81c0`

Scope is pinned Go `6f1263af4e13f70502187053004d4680d582e043` versus the same cluster with only Matching replaced. Frontend, History and Worker stay in Go. All line numbers refer to this snapshot.

## Follow-up evidence, 2026-12-29

The line references and original run below describe the initial audit. Later
[RPC traces](matching-trace.md) span different revisions. The
[handler telemetry comparison](m4-matching-telemetry.md) covers the two
counters previously missing from this snapshot, including tags and counts.
It leaves live scraping open.

* [Direct polls](matching-polls.md) cover deadlines, duplicate IDs, local
  partition counts 0/2/0 and an unrelated surviving worker. [Grouped
  shutdown](matching-cancel-fanout.md) adds remote rejection (52520431808),
  lost reply after application (52522193553), Rust recipients (52524303639)
  and real forwarding (52526123051).
* [Concurrent arrivals](matching-cancel-arrival.md) exposed double counting
  on Rust roots in 52528929803. Releasing registration before the History
  call in `4962ed0a0` restored one cancellation and zero on retry in
  52531244831. All eight started tasks recovered on attempt two.
* [Rejected starts](matching-cancel-reject.md) cover re-registration after
  NotFound (52534635174) and shutdown during transient start errors
  (52537143771). Each run exercised both task types, direct and forwarded,
  on all four Go/Rust root and peer combinations. The transient cases
  recovered on attempt one. Sustained throttling remains open.

### Eager dispatch and changing backlog

I prioritized `GrantEagerDispatch` because History can start an activity
immediately based on the result. A queue change midway through a batch
could let later items bypass waiting work or deny them after earlier items
on the same queue had been admitted. The earlier unrestricted 2/1 check
could not distinguish these behaviors.

Pinned Go's `getEagerDispatchBacklogPriority` in
`service/matching/task_queue_partition_manager.go` memoizes each physical
queue's first reading for one grant request. Rust at `217f43670` called
`mark_alive` and read the priority again for every target. In `835f49249`
the grant loop keys readings by physical queue identity, including empty
results and shared default queues. A new request reads again. Distinct
queues are sampled on first use, without a global lock or atomic snapshot.

[Component job 162554574392](https://github.com/auenkr/temporal-rs/actions/runs/52539857772/job/162554574392)
passed the Go overlay and Rust test. Between two reads the first queue
changed from empty to priority 1 and the second from priority 2 to empty.
Both retained the first readings within the batch and saw the changes in
the next batch. Rust Matching passed 533 library tests with one ignored
and passed formatting. This is a source and component comparison. No
live race was forced between items.

[Live control 52539582511](https://github.com/auenkr/temporal-rs/actions/runs/52539582511)
passed before the change. [Live job 162554574763](https://github.com/auenkr/temporal-rs/actions/runs/52539857772/job/162554574763)
passed on the fixed revision with the same gates. The
[manual workflow](../../.github/workflows/matching-eager-budget.yml)
running `matching_eager_budget`
uses fresh PostgreSQL fixtures and Go peers. At one dispatch per second,
an invalid final item must leave both initial tokens available. Requests
for 4/1/1 yielded 0/1/1 for priorities 5/1/1, 2/0/0 for equal priorities
and 1/1/0 for default/1/5. Immediate repeats yielded zero throughout
within one second. The next live check should exercise a versioned queue
sharing the default backlog with an actively ramping deployment.

### Live backlog change during an eager grant

[Actions 52542269722](https://github.com/auenkr/temporal-rs/actions/runs/52542269722/job/162562843736)
passed at `6158d00a8` with the fix from `835f49249`.
[Artifact 18154551085](https://github.com/auenkr/temporal-rs/actions/runs/52542269722/artifacts/18154551085)
retains the binary hashes, service identities, queue and run IDs and results
for seven days. The [manual workflow](../../.github/workflows/matching-eager-live.yml)
uses disposable PostgreSQL databases and Go peers. The Go overlay and
runner-only Rust edit pause four-item requests after the first decision.
Neither changes the priority lookup, grant count or queue state.

On each fresh queue the client added a priority-2 activity through
`AddActivityTask` while the equal-priority (3) grants were paused. A separate
two-item grant had to return 0/1 for default/version before release and
again after completion. The five-second negligible backlog age stayed
at its default. The paused request had to remain outstanding until release.

| Physical queue order | Go Matching | Rust Matching |
|---|---|---|
| default, version, default, version | 1/1/1/1 | 1/1/1/1 |
| version, default, version, default | 1/0/1/0 | 1/0/1/0 |

The first order shows that an initially empty default queue retained its
decision. The reverse order shows that the default queue was sampled
independently when first reached. The version was outside current and
ramping deployments. Shared default backlog during ramping, actual History
activity execution and the pre-fix live behavior remain untested.

### Eager dispatch during deployment ramping

[Actions 52544404143](https://github.com/auenkr/temporal-rs/actions/runs/52544404143/job/162570239455)
passed all 18 cases at `2975a58ab`. The [manual comparison](../../.github/workflows/matching-eager-ramp.yml)
uses unmodified pinned Go and Rust Matching in separate PostgreSQL fixtures
with Go peers. [Artifact 18153908198](https://github.com/auenkr/temporal-rs/actions/runs/52544404143/artifacts/18153908198)
retains logs, binary hashes and queue IDs for seven days.

Each fresh queue received a routing config and both version records via
SyncDeploymentUserData. The test checked revision and protobuf readback,
then enqueued a priority-3 activity on the default or specified pinned
queue. After six seconds against the five-second threshold, one batch
requested default, current, ramping and unrelated grants at priority 3
with counts 1/1/1/4, then one ramping grant at priority 1.

| Backlog | Ramp | Both implementations in request order |
|---|---|---|
| Default | 0% | 0/0/1/2/1 |
| Default | 50%, 100% | 0/0/0/3/1 |
| Current | 0%, 50%, 100% | 1/0/1/1/1 |
| Ramping | 0%, 50%, 100% | 1/1/0/1/1 |

Current always checked default backlog, even at 100% ramp. Ramping
checked default only at positive percentages. Pinned backlog blocked
only the matching version at equal priority. The final high-priority
item always won capacity. All versions shared four initial tokens at
three dispatches per second. Every repeat returned five zeros before
one third of a second elapsed. No runtime change was needed. This tests
grant eligibility at fixed revisions. Mid-batch routing changes,
workflow hashing and activity execution through History remain separate.

### Deployment routing changes inside one eager batch

[Actions 52546810087](https://github.com/auenkr/temporal-rs/actions/runs/52546810087/job/162578558862)
passed six cases at `cecf03a70`. The [manual workflow](../../.github/workflows/matching-eager-routing.yml)
reuses the disposable first-decision barrier with pinned Go and Rust
Matching and Go peers. The fixed-revision comparison remains separate.
[Artifact 18155324074](https://github.com/auenkr/temporal-rs/actions/runs/52546810087/artifacts/18155324074)
retains the six queue IDs, grants, logs and binary hashes for seven days.

A priority-3 default backlog blocked the first equal-priority item.
While paused, SyncDeploymentUserData advanced routing from revision 1 to
2. The loaded activity partition had to return the new routing and both
version records before a concurrent grant ran. The held order was default,
original current, original ramping, unrelated. The concurrent order omitted
default. Build labels stayed fixed during the role swap.

| Change | Held grants on both servers | Concurrent grants on both servers |
|---|---|---|
| Start ramp from 0% to 50% | 0/0/1/3 | 0/0/4 |
| Stop ramp from 50% to 0% | 0/0/0/4 | 0/1/3 |
| Swap current and ramping at 0% | 0/0/1/3 | 1/0/3 |

The pending priority-4 items kept revision 1 eligibility. Concurrent
requests used revision 2. The priority-5 unrelated item requested five
and received the remainder of four shared tokens. After the concurrent
request, two seconds allowed a full refill at three per second before
release. The post-release grant returned zero within one refill interval.
This covers changes after the first decision with a stable default backlog.
It leaves changes during target resolution and simultaneous backlog
mutation open. No runtime change was needed.

## Runtime evidence

Main CI 51923683157, artifact 17905079949, records `baseline.json` and `rust_matching.json`. Both passed 22 scenarios. Matching PID 10163 used temporal-server-go in the baseline. Candidate PID 16628 used rust/target/release/temporal-server alongside Go Frontend 16645, History 16644 and Worker 16646. Fresh databases isolate each run. Neither the mixed swaps nor the opt-in Rust Worker count here.

Scenarios include workflow_complete, namespace_registration, namespace_update, search_attributes, namespace_rate_limit, workflow_activity, signal, query, update, timer, child_workflow, continue_as_new, cancellation, visibility_list, queue_executors, transfer_dispatch, restart_frontend, restart_history, restart_matching, restart_worker, restart_matching_with_backlog and lose_frontend_while_polling. Several exercise peers only. These are scenario results without RPC hit counts.

The separate Matching workflow 51923683200 passed on attempt 2. In the SQLite Classic/Contention component test, Go owner initialization exceeded its deadline in job 160536662943. Job 160555153925 passed on retry. That run uses a shared-store backlog harness and does not prove live multi-host ownership under load.

## RPC crosswalk

Go line numbers are in `go/service/matching/handler.go`. Rust lines are in `rust/crates/temporal-matching/src/handler.rs`. The RPC names follow `proto/internal/temporal/server/api/matchingservice/v1/service.proto`. Guard columns give the namespace lookup in `inbound.rs`. Its `guards_every_method` test compares the guarded method list to the descriptor. The last column gives relevant scenario or component evidence and the remaining check for each call. Component tests alone do not establish wire equivalence.

| RPC | Go | Rust | Guard | Implementation | Evidence and open check |
|---|---:|---:|---|---|---|
| `PollWorkflowTaskQueue` | 272 | 388 | by_id | `dispatch::poll, poll` | workflow_complete, sticky forwarding open |
| `PollActivityTaskQueue` | 244 | 472 | by_id | `dispatch::poll, poll` | [shutdown during task arrival](matching-cancel-arrival.md) |
| `AddWorkflowTask` | 219 | 346 | by_id | `dispatch::add, backlog` | restart_matching_with_backlog, duplicate add open |
| `AddActivityTask` | 186 | 430 | by_id | `dispatch::add, sessions` | workflow_activity, session admission open |
| `GrantEagerDispatch` | 210 | 103 | by_id | `eager, fc_manager` | [wire exhaustion and per-batch backlog reads](#eager-dispatch-and-changing-backlog) |
| `QueryWorkflow` | 300 | 308 | by_id | `query, pending` | query, forwarded deadline open |
| `RespondQueryTaskCompleted` | 320 | 321 | by_id | `queries.deliver` | query, duplicate or late answer open |
| `DispatchNexusTask` | 558 | 214 | by_id | `nexus::dispatch_nexus` | direct timeout and forwarding open |
| `PollNexusTaskQueue` | 563 | 227 | by_id | `dispatch::poll, StartedTask::Nexus` | empty long poll and cancellation open |
| `RespondNexusTaskCompleted` | 591 | 266 | by_id | `nexus.deliver` | late response and bad token open |
| `RespondNexusTaskFailed` | 604 | 285 | by_id | `nexus.deliver` | handler error vs failure open |
| `CancelOutstandingPoll` | 337 | 666 | by_id | `polls.cancel` | [duplicate IDs](matching-polls.md), [re-registration](matching-cancel-reject.md) |
| `CancelOutstandingWorkerPolls` | 345 | 674 | by_id | `worker_polls::cancel_worker_polls` | [Go peer faults, Rust recipient and forwarded polls on all four pairs](matching-cancel-fanout.md) |
| `CancelOutstandingWorkerPollsPartition` | 352 | 691 | by_id | `worker_polls::cancel_worker_polls_here` | [local counts](matching-polls.md), [grouped requests](matching-cancel-fanout.md) |
| `DescribeTaskQueue` | 361 | 76 | by_id | `describe, reachability` | reference stats_split, enhanced pagination open |
| `DescribeTaskQueuePartition` | 409 | 138 | by_id | `partition stats, physical_queue` | reference stats_split, unloaded queue open |
| `DescribeVersionedTaskQueues` | 392 | 90 | by_id | `describe::describe_versioned_task_queues` | cross-build aggregation open |
| `ListTaskQueuePartitions` | 418 | 863 | by_name | `partitions, resolver` | partition_owners_use_rpc_names_and_configured_write_count, stale ring open |
| `UpdateWorkerBuildIdCompatibility` | 445 | 540 | by_id | `user_data_rpc::update_build_ids, version_sets` | reference build_id_hash, conflicting writes open |
| `GetWorkerBuildIdCompatibility` | 454 | 553 | by_id | `user_data_rpc::build_ids` | ordered set truncation open |
| `GetTaskQueueUserData` | 462 | 641 | by_id | `user_data manager` | only_if_loaded and long poll expiry open |
| `UpdateWorkerVersioningRules` | 427 | 514 | by_id | `user_data_rpc::update_versioning_rules` | version_rules detects_cycles, stale conflict token open |
| `GetWorkerVersioningRules` | 436 | 529 | by_id | `user_data_rpc::versioning_rules` | tombstone and token roundtrip open |
| `SyncDeploymentUserData` | 470 | 564 | by_id | `user_data_rpc::sync_deployment, deployment_sync` | revision conflict open |
| `ApplyTaskQueueUserDataReplicationEvent` | 478 | 114 | by_id | `user_data_replication::apply_replicated_user_data` | stale revision and peer conflict open |
| `GetBuildIdTaskQueueMapping` | 486 | 894 | by_id | `user_data_store.get_task_queues_by_build_id` | post-delete visibility open |
| `ForceLoadTaskQueuePartition` | 518 | 830 | by_id | `force_load, engine` | root_loads_all_children_even_if_one_fails, wire fanout open |
| `ForceUnloadTaskQueue` | 494 | 63 | by_id | `partitions.unload` | restart_matching, was_loaded flags open |
| `ForceUnloadTaskQueuePartition` | 502 | 846 | by_id | `partition_engine, unload` | stale callback test, wire unload race open |
| `DrainSessionWorkerQueue` | 510 | 701 | by_id | `sessions::drain_session_queue` | concurrent drains and exclusive worker open |
| `UpdateTaskQueueUserData` | 526 | 577 | by_id | `user_data_rpc::write_user_data` | concurrent batch CAS failures open |
| `ReplicateTaskQueueUserData` | 534 | 127 | by_id | `user_data_replication::replicate_user_data` | global queue unavailable open |
| `CheckTaskQueueUserDataPropagation` | 542 | 590 | by_id | `user_data_rpc::check_user_data_propagation` | lagging child deadline open |
| `CreateNexusEndpoint` | 617 | 779 | none | `nexus_endpoints` | ownership and duplicate create open |
| `UpdateNexusEndpoint` | 622 | 792 | none | `nexus_endpoints` | version conflict open |
| `DeleteNexusEndpoint` | 627 | 805 | none | `nexus_endpoints` | stale version open |
| `ListNexusEndpoints` | 632 | 818 | none | `nexus_endpoints` | long poll and cursor invalidation open |
| `RecordWorkerHeartbeat` | 638 | 710 | by_id | `workers registry` | expiry and duplicate heartbeat open |
| `ListWorkers` | 651 | 730 | by_id | `workers, workers/query` | filter and page token open |
| `CountWorkers` | 701 | 751 | by_id | `workers, workers/query` | count vs list under eviction open |
| `UpdateTaskQueueConfig` | 742 | 618 | by_id | `user_data_rpc::update_queue_config` | rate override and invalid mask open |
| `DescribeWorker` | 749 | 767 | by_id | `workers, worker_info` | unknown identity and eviction open |
| `UpdateFairnessState` | 717 | 634 | by_id | `empty success in both handlers` | intentional compatibility no-op, direct check open |
| `CheckTaskQueueVersionMembership` | 550 | 605 | by_id | `user_data_rpc::check_version_membership` | stale membership and routing open |

44 declared unary RPCs, 44 Go RPC handlers plus two lifecycle methods and four private helpers, 44 guarded Rust methods and 44 Rust handler methods excluding the async test. One deliberate no-op leaves 43 other handlers. Of the 44 guards, 39 use ID, one uses name and four Nexus endpoint operations have no namespace lookup.

## Configuration field inventory

The 123 assignments in the Go `config.go` Config constructor include subscriptions and fixed providers. Rows count assignments, so subscriptions can repeat a setting. Rust locations are source references, up to three per field, relative to temporal-matching/src or rust/crates for shared infrastructure. A reference alone does not verify runtime changes or equivalent defaults.

| Go line | Field | Go source | Rust reference or disposition |
|---:|---|---|---|
| 294 | `PersistenceMaxQPS` | `dynamicconfig.MatchingPersistenceMaxQPS.Get(dc)` | temporal-server/src/startup/persistence.rs:171 |
| 295 | `PersistenceGlobalMaxQPS` | `dynamicconfig.MatchingPersistenceGlobalMaxQPS.Get(dc)` | temporal-server/src/startup/persistence.rs:172 |
| 296 | `PersistenceNamespaceMaxQPS` | `dynamicconfig.MatchingPersistenceNamespaceMaxQPS.Get(dc)` | temporal-server/src/startup/persistence.rs:173 |
| 297 | `PersistenceGlobalNamespaceMaxQPS` | `dynamicconfig.MatchingPersistenceGlobalNamespaceMaxQPS.Get(dc)` | temporal-server/src/startup/persistence.rs:174 |
| 298 | `PersistencePerShardNamespaceMaxQPS` | `dynamicconfig.DefaultPerShardNamespaceRPSMax` | Go zero disables this limit. Rust installs a shard limit only for History in startup/persistence.rs:209 |
| 299 | `PersistenceDynamicRateLimitingParams` | `dynamicconfig.MatchingPersistenceDynamicRateLimitingParams.Get(dc)` | temporal-server/src/startup/persistence.rs:175 |
| 300 | `PersistenceQPSBurstRatio` | `dynamicconfig.PersistenceQPSBurstRatio.Get(dc)` | temporal-server/src/startup/persistence.rs:215 |
| 301 | `HistoryMaxPageSize` | `dynamicconfig.MatchingHistoryMaxPageSize.Get(dc)` | query.rs:151 |
| 302 | `EnableDeployments` | `dynamicconfig.EnableDeployments.Get(dc)` | Unused in pinned Matching. Deployment versions have a separate gate |
| 303 | `EnableDeploymentVersions` | `dynamicconfig.EnableDeploymentVersions.Get(dc)` | config.rs:139 |
| 304 | `UseRevisionNumberForWorkerVersioning` | `dynamicconfig.UseRevisionNumberForWorkerVersioning.Get(dc)` | engine.rs:519 |
| 305 | `EnableTaskQueueUserDataRevisionMerge` | `dynamicconfig.MatchingEnableTaskQueueUserDataRevisionMerge.Get(dc)` | user_data_replication.rs:69 |
| 306 | `TaskQueueUserDataReplicationEvents` | `dynamicconfig.TaskQueueUserDataReplicationEvents.Get(dc)` | Gap, no wide replication event logger |
| 307 | `MaxTaskQueuesInDeployment` | `dynamicconfig.MatchingMaxTaskQueuesInDeployment.Get(dc)` | Unused in pinned Matching |
| 308 | `MaxVersionsInTaskQueue` | `dynamicconfig.MatchingMaxVersionsInTaskQueue.Get(dc)` | config.rs:138, user_data_rpc.rs:474 |
| 309 | `RPS` | `dynamicconfig.MatchingRPS.Get(dc)` | inbound.rs:62 |
| 310 | `NamespaceRPS` | `dynamicconfig.MatchingNamespaceRPS.Get(dc)` | inbound.rs:63 |
| 311 | `MaxLoadedSingleSessionQueuesGlobal` | `dynamicconfig.MatchingMaxLoadedSingleSessionQueuesGlobal.Get(dc)` | engine.rs:96 |
| 312 | `OperatorRPSRatio` | `dynamicconfig.OperatorRPSRatio.Get(dc)` | temporal-server/src/services/matching.rs:165, temporal-server/src/startup/persistence.rs:214, temporal-rpc/src/inbound.rs:90 |
| 313 | `PollWaitForNamespaceRateLimitToken` | `dynamicconfig.PollWaitForNamespaceRateLimitToken.Get(dc)` | temporal-rpc/src/inbound.rs:117, temporal-rpc/src/inbound.rs:466 |
| 314 | `RangeSize` | `100000` | config.rs:18, 100,000 IDs per lease |
| 315 | `EnableFairnessSub` | `dynamicconfig.MatchingEnableFairness.Subscribe(dc)` | engine.rs:212, engine.rs:348 |
| 316 | `GetTasksBatchSize` | `dynamicconfig.MatchingGetTasksBatchSize.Get(dc)` | config.rs:80 |
| 317 | `GetTasksReloadAt` | `dynamicconfig.MatchingGetTasksReloadAt.Get(dc)` | config.rs:82 |
| 318 | `UpdateAckInterval` | `dynamicconfig.MatchingUpdateAckInterval.Get(dc)` | config.rs:88 |
| 319 | `MetadataUpdateOnAppendInterval` | `dynamicconfig.MatchingMetadataUpdateOnAppendInterval.Get(dc)` | config.rs:89 |
| 320 | `MaxTaskQueueIdleTime` | `dynamicconfig.MatchingMaxTaskQueueIdleTime.Get(dc)` | config.rs:98 |
| 321 | `LongPollExpirationInterval` | `dynamicconfig.MatchingLongPollExpirationInterval.Get(dc)` | config.rs:94 |
| 322 | `BacklogTaskForwardTimeout` | `dynamicconfig.MatchingBacklogTaskForwardTimeout.Get(dc)` | config.rs:63 |
| 323 | `ValidatorBatchSize` | `dynamicconfig.MatchingValidatorBatchSize.Get(dc)` | config.rs:71 |
| 324 | `ValidatorValidationThreshold` | `dynamicconfig.MatchingValidatorValidationThreshold.Get(dc)` | config.rs:72 |
| 325 | `ForwardPollRetryMaxInterval` | `dynamicconfig.MatchingForwardPollRetryMaxInterval.Get(dc)` | config.rs:68 |
| 326 | `MaxTaskDeleteBatchSize` | `dynamicconfig.MatchingMaxTaskDeleteBatchSize.Get(dc)` | config.rs:85 |
| 327 | `TaskDeleteInterval` | `dynamicconfig.MatchingTaskDeleteInterval.Get(dc)` | config.rs:86 |
| 328 | `OutstandingTaskAppendsThreshold` | `dynamicconfig.MatchingOutstandingTaskAppendsThreshold.Get(dc)` | config.rs:91 |
| 329 | `MaxTaskBatchSize` | `dynamicconfig.MatchingMaxTaskBatchSize.Get(dc)` | config.rs:84 |
| 330 | `ThrottledLogRPS` | `dynamicconfig.MatchingThrottledLogRPS.Get(dc)` | Gap, no throttled logger |
| 331 | `NumTaskqueueWritePartitions` | `dynamicconfig.MatchingNumTaskqueueWritePartitions.Get(dc)` | config.rs:77, handler.rs:46, handler.rs:1013 |
| 332 | `NumTaskqueueReadPartitions` | `dynamicconfig.MatchingNumTaskqueueReadPartitions.Get(dc)` | config.rs:76, rate_limits.rs:141, rate_limits.rs:262 |
| 333 | `NumTaskqueueReadPartitionsSub` | `dynamicconfig.MatchingNumTaskqueueReadPartitions.Subscribe(dc)` | config.rs:76, rate_limits.rs:141, rate_limits.rs:262 |
| 334 | `BreakdownMetricsByTaskQueue` | `dynamicconfig.MetricsBreakdownByTaskQueue.Get(dc)` | config.rs:120, workers/metrics.rs:26 |
| 335 | `BreakdownMetricsByPartition` | `dynamicconfig.MetricsBreakdownByPartition.Get(dc)` | config.rs:121 |
| 336 | `BreakdownMetricsByBuildID` | `dynamicconfig.MetricsBreakdownByBuildID.Get(dc)` | config.rs:122 |
| 337 | `EnableWorkerPluginMetrics` | `dynamicconfig.MatchingEnableWorkerPluginMetrics.Get(dc)` | workers/metrics.rs:24 |
| 338 | `EnablePollerAutoscalingMetrics` | `dynamicconfig.MatchingEnablePollerAutoscalingMetrics.Get(dc)` | workers/metrics.rs:25 |
| 339 | `ExternalPayloadsEnabled` | `dynamicconfig.ExternalPayloadsEnabled.Get(dc)` | workers/metrics.rs:27 |
| 340 | `EnableWorkerConfigEvents` | `dynamicconfig.MatchingEnableWorkerConfigEvents.Get(dc)` | Gap, worker config event emission absent |
| 341 | `EnableWorkerMetricsEvents` | `dynamicconfig.MatchingEnableWorkerMetricsEvents.Get(dc)` | Gap, worker metrics event emission absent |
| 342 | `WorkerMetricsEventInterval` | `dynamicconfig.MatchingWorkerMetricsEventInterval.Get(dc)` | Gap, worker metrics event interval inactive |
| 343 | `WorkerRegistryNumBuckets` | `dynamicconfig.MatchingWorkerRegistryNumBuckets.Get(dc)` | workers.rs:159 |
| 344 | `WorkerRegistryEntryTTL` | `dynamicconfig.MatchingWorkerRegistryEntryTTL.Get(dc)` | workers.rs:165 |
| 345 | `WorkerRegistryMinEvictAge` | `dynamicconfig.MatchingWorkerRegistryMinEvictAge.Get(dc)` | workers.rs:166 |
| 346 | `WorkerRegistryMaxEntries` | `dynamicconfig.MatchingWorkerRegistryMaxEntries.Get(dc)` | workers.rs:164 |
| 347 | `WorkerRegistryEvictionInterval` | `dynamicconfig.MatchingWorkerRegistryEvictionInterval.Get(dc)` | workers.rs:167 |
| 348 | `ForwarderMaxOutstandingPolls` | `dynamicconfig.MatchingForwarderMaxOutstandingPolls.Get(dc)` | config.rs:64 |
| 349 | `ForwarderMaxOutstandingTasks` | `dynamicconfig.MatchingForwarderMaxOutstandingTasks.Get(dc)` | config.rs:65 |
| 350 | `ForwarderMaxRatePerSecond` | `dynamicconfig.MatchingForwarderMaxRatePerSecond.Get(dc)` | config.rs:66 |
| 351 | `SessionWorkerQueueDrainMaxRatePerSecond` | `dynamicconfig.MatchingSessionWorkerQueueDrainMaxRatePerSecond.Get(dc)` | config.rs:75 |
| 352 | `ForwarderMaxChildrenPerNode` | `dynamicconfig.MatchingForwarderMaxChildrenPerNode.Get(dc)` | config.rs:67 |
| 353 | `AlignMembershipChange` | `dynamicconfig.MatchingAlignMembershipChange.Get(dc)` | temporal-server/src/startup/membership.rs:67 |
| 354 | `GradualMembershipChange` | `dynamicconfig.MatchingGradualMembershipChange.Get(dc)` | temporal-server/src/startup/membership.rs:68 |
| 355 | `ShutdownDrainDuration` | `dynamicconfig.MatchingShutdownDrainDuration.Get(dc)` | temporal-server/src/services/matching.rs:327 |
| 356 | `VersionCompatibleSetLimitPerQueue` | `dynamicconfig.VersionCompatibleSetLimitPerQueue.Get(dc)` | user_data_rpc.rs:366 |
| 357 | `VersionBuildIdLimitPerQueue` | `dynamicconfig.VersionBuildIdLimitPerQueue.Get(dc)` | user_data_rpc.rs:369 |
| 358 | `AssignmentRuleLimitPerQueue` | `dynamicconfig.AssignmentRuleLimitPerQueue.Get(dc)` | user_data_rpc.rs:263 |
| 359 | `RedirectRuleLimitPerQueue` | `dynamicconfig.RedirectRuleLimitPerQueue.Get(dc)` | user_data_rpc.rs:286 |
| 360 | `RedirectRuleMaxUpstreamBuildIDsPerQueue` | `dynamicconfig.RedirectRuleMaxUpstreamBuildIDsPerQueue.Get(dc)` | user_data_rpc.rs:270 |
| 361 | `DeletedRuleRetentionTime` | `dynamicconfig.MatchingDeletedRuleRetentionTime.Get(dc)` | user_data_rpc.rs:211 |
| 362 | `PollerHistoryTTL` | `dynamicconfig.PollerHistoryTTL.Get(dc)` | config.rs:137 |
| 363 | `EnableMatchingFanOutForPollCancellation` | `dynamicconfig.EnableMatchingFanOutForPollCancellation.Get(dc)` | worker_polls.rs:89 |
| 364 | `ReachabilityBuildIdVisibilityGracePeriod` | `dynamicconfig.ReachabilityBuildIdVisibilityGracePeriod.Get(dc)` | describe.rs:302 |
| 365 | `ReachabilityCacheOpenWFsTTL` | `dynamicconfig.ReachabilityCacheOpenWFsTTL.Get(dc)` | reachability.rs:53 |
| 366 | `ReachabilityCacheClosedWFsTTL` | `dynamicconfig.ReachabilityCacheClosedWFsTTL.Get(dc)` | reachability.rs:54 |
| 367 | `TaskQueueLimitPerBuildId` | `dynamicconfig.TaskQueuesPerBuildIdLimit.Get(dc)` | user_data_rpc.rs:350 |
| 368 | `GetUserDataLongPollTimeout` | `dynamicconfig.MatchingGetUserDataLongPollTimeout.Get(dc)` | config.rs:134 |
| 369 | `GetUserDataRefresh` | `dynamicconfig.MatchingGetUserDataRefresh.Get(dc)` | config.rs:136 |
| 370 | `EphemeralDataUpdateInterval` | `dynamicconfig.MatchingEphemeralDataUpdateInterval.Get(dc)` | config.rs:70 |
| 371 | `DeploymentVersionMonitorGracePeriod` | `dynamicconfig.MatchingDeploymentVersionMonitorGracePeriod.Get(dc)` | config.rs:111 |
| 372 | `DeploymentVersionMonitorInterval` | `dynamicconfig.MatchingDeploymentVersionMonitorInterval.Get(dc)` | config.rs:112 |
| 373 | `BacklogMetricsEmitInterval` | `dynamicconfig.MatchingBacklogMetricsEmitInterval.Get(dc)` | config.rs:96 |
| 374 | `PriorityBacklogForwarding` | `dynamicconfig.MatchingPriorityBacklogForwarding.Get(dc)` | config.rs:69 |
| 375 | `BacklogNegligibleAge` | `dynamicconfig.MatchingBacklogNegligibleAge.Get(dc)` | config.rs:60 |
| 376 | `MaxWaitForPollerBeforeFwd` | `dynamicconfig.MatchingMaxWaitForPollerBeforeFwd.Get(dc)` | config.rs:62 |
| 377 | `QueryPollerUnavailableWindow` | `dynamicconfig.QueryPollerUnavailableWindow.Get(dc)` | config.rs:133 |
| 378 | `WorkerControllerNoPollerHookWindow` | `dynamicconfig.WorkerControllerNoPollerHookWindow.Get(dc)` | hooks.rs has no installed production controller. Go also needs a hook |
| 379 | `EmitTaskDispatchLatencyAtPoll` | `dynamicconfig.MatchingEmitTaskDispatchLatencyAtPoll.Get(dc)` | config.rs:73 |
| 380 | `QueryWorkflowTaskTimeoutLogRate` | `dynamicconfig.MatchingQueryWorkflowTaskTimeoutLogRate.Get(dc)` | query.rs:93 |
| 381 | `MembershipUnloadDelay` | `dynamicconfig.MatchingMembershipUnloadDelay.Get(dc)` | temporal-server/src/services/matching.rs:220 |
| 382 | `TaskQueueInfoByBuildIdTTL` | `dynamicconfig.TaskQueueInfoByBuildIdTTL.Get(dc)` | engine.rs:220 |
| 383 | `PriorityLevels` | `dynamicconfig.MatchingPriorityLevels.Get(dc)` | config.rs:78 |
| 384 | `FairnessKeyRateLimitCacheSize` | `dynamicconfig.MatchingFairnessKeyRateLimitCacheSize.Get(dc)` | Go cache is read only in tests. No runtime parity claim |
| 385 | `MaxFairnessKeyWeightOverrides` | `dynamicconfig.MatchingMaxFairnessKeyWeightOverrides.Get(dc)` | user_data_rpc.rs:605 |
| 386 | `EnableTaskQueueConcurrencyLimits` | `dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Get(dc)` | engine.rs:377, engine.rs:593, user_data_rpc.rs:652 |
| 387 | `EnableTaskQueueConcurrencyLimitsSub` | `dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Subscribe(dc)` | engine.rs:377, engine.rs:593, user_data_rpc.rs:652 |
| 388 | `MaxTaskQueueConcurrencyLimit` | `dynamicconfig.MatchingMaxTaskQueueConcurrencyLimit.Get(dc)` | user_data_rpc.rs:658 |
| 389 | `MaxIDLengthLimit` | `dynamicconfig.MaxIDLengthLimit.Get(dc)` | client/registration.rs:178, eager.rs:59 |
| 391 | `AdminNamespaceToPartitionDispatchRate` | `dynamicconfig.AdminMatchingNamespaceToPartitionDispatchRate.Get(dc)` | engine.rs:202, rate_limits.rs:123, rate_limits.rs:265 |
| 392 | `AdminNamespaceToPartitionRateSub` | `dynamicconfig.AdminMatchingNamespaceToPartitionDispatchRate.Subscribe(dc)` | engine.rs:202, rate_limits.rs:123, rate_limits.rs:265 |
| 393 | `AdminNamespaceTaskqueueToPartitionDispatchRate` | `dynamicconfig.AdminMatchingNamespaceTaskqueueToPartitionDispatchRate.Get(dc)` | engine.rs:205, rate_limits.rs:132, rate_limits.rs:268 |
| 394 | `AdminNamespaceTaskqueueToPartitionRateSub` | `dynamicconfig.AdminMatchingNamespaceTaskqueueToPartitionDispatchRate.Subscribe(dc)` | engine.rs:205, rate_limits.rs:132, rate_limits.rs:268 |
| 396 | `VisibilityPersistenceMaxReadQPS` | `dynamicconfig.VisibilityPersistenceMaxReadQPS.Get(dc)` | temporal-server/src/services/matching.rs:163 |
| 397 | `VisibilityPersistenceMaxWriteQPS` | `dynamicconfig.VisibilityPersistenceMaxWriteQPS.Get(dc)` | temporal-server/src/services/matching.rs:164 |
| 398 | `VisibilityPersistenceSlowQueryThreshold` | `dynamicconfig.VisibilityPersistenceSlowQueryThreshold.Get(dc)` | temporal-server/src/services/matching.rs:166 |
| 399 | `EnableReadFromSecondaryVisibility` | `dynamicconfig.EnableReadFromSecondaryVisibility.Get(dc)` | temporal-server/src/services/matching.rs:167 |
| 400 | `VisibilityEnableShadowReadMode` | `dynamicconfig.VisibilityEnableShadowReadMode.Get(dc)` | temporal-server/src/services/matching.rs:168 |
| 401 | `VisibilityDisableOrderByClause` | `dynamicconfig.VisibilityDisableOrderByClause.Get(dc)` | Elasticsearch list option, outside Matching count path |
| 402 | `VisibilityEnableManualPagination` | `dynamicconfig.VisibilityEnableManualPagination.Get(dc)` | Elasticsearch list option, outside Matching count path |
| 404 | `ListNexusEndpointsLongPollTimeout` | `dynamicconfig.MatchingListNexusEndpointsLongPollTimeout.Get(dc)` | nexus_endpoints.rs:113 |
| 405 | `NexusEndpointsRefreshInterval` | `dynamicconfig.MatchingNexusEndpointsRefreshInterval.Get(dc)` | nexus_endpoints.rs:112 |
| 406 | `MinDispatchTaskTimeout` | `nexusoperations.MinDispatchTaskTimeout.Get(dc)` | nexus.rs:40 |
| 407 | `LatencySensitiveMinDispatchTimeout` | `dynamicconfig.MatchingLatencySensitiveMinDispatchTimeout.Get(dc)` | nexus.rs:36 |
| 409 | `PollerScalingBacklogAgeScaleUp` | `dynamicconfig.MatchingPollerScalingBacklogAgeScaleUp.Get(dc)` | config.rs:103 |
| 410 | `PollerScalingWaitTime` | `dynamicconfig.MatchingPollerScalingWaitTime.Get(dc)` | config.rs:100 |
| 411 | `PollerScalingDecisionsPerSecond` | `dynamicconfig.MatchingPollerScalingDecisionsPerSecond.Get(dc)` | config.rs:101 |
| 412 | `PollerScalingTaskAddToDispatchRatio` | `dynamicconfig.MatchingPollerScalingTaskAddToDispatchRatio.Get(dc)` | config.rs:106 |
| 413 | `EnablePollerScalingDecisionMetrics` | `dynamicconfig.MatchingEnablePollerScalingDecisionMetrics.Get(dc)` | config.rs:109 |
| 414 | `UseSignalsV2ForPollerScaling` | `dynamicconfig.MatchingUseSignalsV2ForPollerScaling.Get(dc)` | config.rs:107 |
| 416 | `FairnessCounter` | `dynamicconfig.MatchingFairnessCounter.Get(dc)` | config.rs:113 |
| 417 | `FairnessPassDither` | `dynamicconfig.MatchingFairnessPassDither.Get(dc)` | config.rs:92 |
| 418 | `PartitionScaleAllowedDrift` | `dynamicconfig.MatchingPartitionScaleAllowedDrift.Get(dc)` | config.rs:118 |
| 419 | `PartitionScaleManagerSettings` | `dynamicconfig.MatchingPartitionScaleManager.Get(dc)` | config.rs:115 |
| 421 | `LogAllReqErrors` | `dynamicconfig.LogAllReqErrors.Get(dc)` | temporal-rpc/src/inbound.rs:116 |
| 423 | `RateLimitFractionProvider` | `defaultTaskQueueRateLimitFractionProvider` | engine.rs:208 supplies 1.0 as in rate_limit_fraction_provider.go:36 |

The 123 fields comprise 115 getters, five subscriptions and three fixed defaults or providers. The subscriptions cover fairness, read partitions, concurrency and two admin dispatch rates. `config.rs` resolves task queue properties by namespace, queue and type, while `engine.rs` and `rate_limits.rs` own subscriptions. In `fx.go` the additional reads are MaxServiceErrorMessageLength (`temporal-rpc/src/inbound.rs:115`), MatchingPartitionScaler (`config.rs:119`) and the write partition count already listed. Verify changes while polls and backlog readers are active. Tests of static defaults cannot prove a subscriber wakes or releases its subscription.

## Production dependency checklist

| Go provider or lifecycle | Rust production path | Guard and acceptance work |
|---|---|---|
| `service.go`, `fx.go`, `Handler.Start/Stop` | `temporal-server/src/cli.rs`, `services/mod.rs`, `services/matching.rs::build`, `watch_ownership`, `start`, `drain`, `stop` | Explicit Matching role, internode gRPC 7235 and membership 6935 in the embedded template. Health starts non-serving, then ownership watch and engine start before serving. Drain marks membership, stop cancels jobs and closes visibility. Verify rolling replacement with outstanding polls and changing ownership. |
| gRPC server, metadata, service errors, telemetry, retry and quota interceptors | `MatchingServiceServer<Guarded<Handler>>`, gzip, BaggageLayer, `inbound.rs`, `temporal-rpc/src/inbound.rs`, `startup/serve.rs` | Use configured internode TLS. Three polls may wait for namespace tokens, two worker cancellation methods have priority 2, operator calls take operator priority. Namespace lookup falls back to the empty name on failure. Check missing namespace, deadlines, retries, rate-limit reasons and status details over the wire. |
| Namespace registry, cluster metadata and ring resolver | `startup/shared.rs`, `services/matching.rs::parts`, `services.rs::NodeServices::new` | Namespace registry, current cluster, numeric cluster ID, local host and partition route must agree with Go. Peer Matching client handles forwarding, user data and worker calls. Check sticky ownership, partition expansion and loss of a remote owner. |
| Persistence and lease ownership | `startup/persistence.rs`, `persistence.rs`, `backlog`, `lease_turns.rs`, `services.rs` | Provision compatible SQL schemas, standard and fair task managers, user data and build ID index. Check stale lease rejection, restart with backlog and fair/standard transitions. PostgreSQL, MySQL and SQLite component evidence is separate from the PostgreSQL process comparison. |
| History and concurrency clients | `services/matching.rs::parts`, `client`, `dispatch.rs`, `fc_manager.rs` | The retryable History client also supplies concurrency calls. Go History stays live. Check transient start failures, validation, slot exhaustion and release on cancellation. |
| Deployment and visibility | `services/matching.rs::visibility`, `client/registration.rs`, `describe.rs`, `reachability.rs` | SQL visibility, search attribute metadata/cache and namespace aliases drive counts. Go Worker and History execute deployment workflows. Check delayed visibility and registration conflicts. |
| Namespace replication queue | `services/matching.rs::build`, `user_data_replication.rs` | Created only for global namespaces. The separate `server()` helper omits it. Verify publication and replay with Go peer consumers, including stale revisions. |
| Nexus endpoint manager, worker registry, time and metrics | `services.rs`, `nexus_endpoints.rs`, `workers.rs`, `partition_jobs.rs`, `scale_manager` | SQL endpoint persistence, local buckets and TTL eviction, clock, metrics and dynamic config are required. Verify old cursors, expiry, new owner reload and rate changes. |

## Original gaps and test priority at `150e81c0`

1. Keep the Go-only control and swap only Matching. Capture direct per-RPC responses, status details, cancellation and persistence side effects. The 22 passing scenarios have no method-level trace. In particular the `UpdateFairnessState` empty success is deliberate in both implementations. No method is credited as fully differentially tested from descriptor registration alone.
2. Reproduce the SQLite initialization timeout under contention. Check stale writes and actual delivery across handover. A green retry does not identify its cause. Correlate with the single-service restart scenarios separately.
3. Trace metrics before claiming operational equivalence. Go `handler.go` uses `opMetricsHandler` (154), `recordNexusTaskRequest` (173), `namespaceName` (724) and `reportForwardedPerTaskQueueCounter` (732). Rust resolves namespaces in `inbound.rs` and has queue tags in `engine.rs`, but no matching handler emission of `NEXUS_TASK_REQUESTS` or `FORWARDED_PER_TASK_QUEUE_COUNTER` was found. `temporal-client/src/metered.rs` counts client forwarding and `matcher.rs` counts priority backlog forwarding. Compare names, tags and multiplicity independently. Five logging or event settings above also lack corresponding production behavior.
4. `.github/workflows/matching.yml` runs the guarded descriptor test and Rust component suites. `tests/reference.rs` consumes ten Go reference families covering queue names, stats splits, activity poll conversion, build ID hashing, ramps, compact8, weights, next level, limiter and bits. These measure algorithms. Live request equivalence still needs all-Go and Rust-Matching-only controls with the same callers and identical configuration.
