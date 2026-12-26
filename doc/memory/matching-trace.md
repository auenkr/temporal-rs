# Matching RPC evidence

## Default paired run

Actions 51935832304, artifact 17908350382, revision `b9448575b1a3aaab4a7e65627c91f077f09d04d3` passed 22 scenarios on each side with 10 iterations for repeatable scenarios. `evals.yml` with `matching_trace=true` and `scenario=all` builds pinned Go clients via a temporary Go overlay and the unmodified release Rust binary. Each run has its own database pair. The harness verifies all four service executable paths and PIDs. Only Matching changes implementation. The Go Matching process has no trace environment, excluding internal self-calls on both sides.

The trace samples the active scenario at call start. One append per completed invocation records only that window, caller role, full method and client status. Concurrent system workers, retries and calls that finish after a window closes count. A process killed before return cannot log the call. A window does not imply causality. `comparison.tsv` gives both multiplicities, `summary.md` compares sets without multiplicities. A method is observed if either side logged it, paired if a window/role/status tuple occurs on both sides, exact if the complete sets agree. No message bodies, error strings, metadata or identifiers are collected. Successful client status alone does not establish payload equality, negative-case coverage or persistent effects.

The default suite observed and paired **13/44**, including **9 exact** and **4 partial**. The other 31 methods need focused runs. Exact sets were AddActivityTask, AddWorkflowTask, CancelOutstandingPoll, CancelOutstandingWorkerPolls, DescribeTaskQueue, ForceUnloadTaskQueuePartition, QueryWorkflow, RecordWorkerHeartbeat and RespondQueryTaskCompleted. The workflow_complete and transfer_dispatch gates require successful History adds and Frontend polls for workflow and activity tasks respectively. In the first run 51933397589 both scenario suites passed but the report incorrectly required an activity RPC in workflow_activity. Neither client made that call there. Explicit transfer dispatch recorded 10 successful activity adds and polls on each side.

## Focused assignments and behavioral evidence

Count only the additional methods listed here when forming a union. Each run has its own revision. The union is not a run of a single integrated binary.

| Owner | Additional methods | Paired status evidence | Separate semantic checks |
|---|---|---|---|
| M9 | CountWorkers, DescribeTaskQueuePartition, DescribeVersionedTaskQueues, DescribeWorker, ListTaskQueuePartitions, ListWorkers | 51936952477 `94880773`, six OK pairs plus missing worker and invalid/unloaded partitions | Filtered heartbeat count/list, worker detail, versioned stats, ownership, priority stats and pollers |
| M10 | CancelOutstandingWorkerPollsPartition, DrainSessionWorkerQueue, GrantEagerDispatch | 51936466222 `72349e0d`, 18, 6 and 3 OK per side plus 3 and 9 InvalidArgument for drain and grant | Cancellation counts and survivor, sticky unload, rejected normal drain, ordered eager grants and invalid counts |
| M11 | UpdateFairnessState, UpdateTaskQueueConfig | 51936169243 `e06bd931`, six OK each per side | Empty legacy response, unchanged config, 27 to 9 weighted dispatch and 18 to 18 isolated budgets |
| M6 | ForceLoadTaskQueuePartition (ForceUnloadTaskQueuePartition also appears in default) | 51938655528 `fe3a8035`, paired 12 loads and 16 unloads after isolating auto-reload | Root and child transitions, repeated requests, flags and OnlyIfLoaded |
| M8 | CreateNexusEndpoint, DeleteNexusEndpoint, UpdateNexusEndpoint, DispatchNexusTask, RespondNexusTaskCompleted, RespondNexusTaskFailed | 51936758682 `d351a6e4`, 99 calls per side across nine methods, 16 equal status pairs | Versions, pages, task tokens, dispatch results, failures, timeout, cancellation and late errors |
| M2 | ApplyTaskQueueUserDataReplicationEvent, CheckTaskQueueUserDataPropagation, CheckTaskQueueVersionMembership, GetBuildIdTaskQueueMapping, GetTaskQueueUserData, GetWorkerBuildIdCompatibility, GetWorkerVersioningRules, ReplicateTaskQueueUserData, SyncDeploymentUserData, UpdateTaskQueueUserData, UpdateWorkerBuildIdCompatibility, UpdateWorkerVersioningRules | 51938116851 `95649230`, identical sets and counts on all 12 | Deployment revisions 3,2,4 read as 3,3,4, stale CAS and rule token rejection, propagation, tombstone revival, routed poll after restart |

## Scanner infrastructure control

On main `150e81c03fb8327e3cb69c3ed53b8516bca6bffa`, scanner 51923683119 attempt 1 finished with 34 successful jobs and one failure. Job 160536663703 (`mysql8 / handoff-go-rust`) failed at 2026-12-26 10:34:14 UTC in Docker initialization. The daemon reported `failed to bind host port for 0.0.0.0:33306:172.18.0.2:3306/tcp: address already in use`. No checkout or assertion ran. The previous green job 160454650726 (51898021162, `6fab8aeb`) used the same 33306:3306 mapping and mysql:8.4 digest `sha256:40cbe63f35f4ebcf8261d4bf3eceabce8a7d0043fef38b36315206a0c91a60ea`, reached healthy and passed. Neither scanner nor Matching changed between these revisions. Only the failed job was requested again after rechecking the remote SHA.

Attempt 2 ran job 160587291200 successfully. All 35 scanner jobs and all 13 main workflows passed, with remote main unchanged.

## Transport diagnosis and total

The seven distinct rows above (default plus six focused groups) cover **43 observed, 43 paired, 1 untested** across independent revisions. This is a union of client status evidence. The default 13 are not all individually asserted and a shared status does not close a behavioral gap. M9 follow-up 51939659973 covers exact pagination tokens and malformed cursors. M11 51938224861 covers 648 unique activity deliveries each during a live rate change. M6 51939264330 covers 192 successful handoffs after a crash. Those extend behavior without adding methods.

Go `common/rpc/grpc.go` converts errors through `serviceerrors.FromStatus` before generated callers regain control. Some appear as Unknown in the initial overlay. Diagnostic 51936700916 (`9891fcc2`) uses grpc.OnFinish to retain the transport code. Run 51939133593 (`f6d0e6a9`) additionally records the finish window and marks Matching StopService from immediately before SIGTERM until it returns. `completion.tsv` separates the two intervals. The normal phase includes downtime and reconnects. It cannot prove whether a call started after exit.

| Polls finishing during SIGTERM | Go OK | Go Unavailable | Rust OK | Rust Unavailable |
|---|---:|---:|---:|---:|
| Activity | 238 | 0 | 0 | 186 |
| Nexus | 63 | 1 | 0 | 66 |
| Workflow | 230 | 1 | 0 | 173 |

The repeatable three-poll gap is assigned to M10. Polls started in earlier windows can span a later Matching shutdown. Rust stops the transport before engine shutdown in `startup/running.rs` and closes connections after grace in `startup/serve.rs`. For ListNexusEndpoints both sides reported four Unavailable during termination and two Canceled outside scenarios. For RecordWorkerHeartbeat the backlog restart had five versus one Unavailable outside the marker and zero versus two inside. QueryWorkflow's extra Go error in the first run did not recur. AddWorkflowTask showed 11 Go versus zero Rust Unavailable outside the marker in restart_matching. A timed post-exit control is needed to distinguish reconnect timing from retry behavior.

## Post-exit dispatch and drain controls

Actions 51943731203 passed at `6eb680961` on `wip/m5-matching-post-exit` with `matching_trace=true`, `scenario=matching_post_exit`, `iterations=3`. This isolated control uses the original service implementations. Only after the process exits does the harness start a workflow, then hold Matching offline for five seconds after the start acknowledgement. Direct AddWorkflowTask calls on a separate unpolled queue at offsets 0, 1, 3 and 5 seconds all returned Unavailable (12 per implementation). The same client retried after restart using WaitForReady. Each of three retries succeeded and produced a backlog of one. The synthetic queue tests transport and storage only.

For the real workflow, History recorded zero completed adds during the five-second offline interval on both sides. During recovery both showed two Unavailable and three OK. Before restart one task was scheduled and none started. After recovery the original execution had one scheduled, started and completed task, one execution completion, no workflow task failure or timeout and the expected typed result. The overlay identifies test traffic by a fixed prefix in memory and records no workflow ID. The first report 51941518860 expected an offline History RPC on every iteration. Neither membership routing nor scheduling guarantees that, so the explicit direct probes now enforce the outage while History delivery is checked independently. This result does not require equal retry counts under uncontrolled timing.

The M10 focused control 51940002755 on `d65fb4ea` checked six empty OK responses on graceful shutdown and three Unavailable on SIGKILL per implementation per poll method. With the production change alone applied over `f6d0e6a9`, broad run 51941325965 at `64c954707` passed 22 windows. Go returned 631 OK during the two Matching stops. Rust returned 409 OK and 67 Unavailable, all errors in the first stop (18 activity, 19 Nexus, 30 workflow). The completion marker cannot distinguish new calls during shutdown from pending calls. Concurrent arrivals require a separate control.

## Combined candidate `16d877fc3efe2211df5d528a7e5c49ceca2276fe`

Correction after checking exact names in the artifacts: 43 distinct methods were paired. `ForceUnloadTaskQueue` was absent. The earlier count mistakenly labeled `ForceUnloadTaskQueuePartition` as the legacy RPC. Each row below identifies its own evidence. To reproduce the union, take the default 13 and the additional methods named in the six assignment rows above. A method appearing in several jobs counts once. Exact means identical sets within that job, regardless of retry multiplicity. A successful job can include partial background sets.

| Actions run | Selector | Paired / exact sets | Additional distinct methods |
|---|---|---:|---:|
| 51943821058 | all | 13 / 8 | 13 |
| 51942871413 | matching_describe | Six assigned methods matched, including counts | 6 |
| 51942898538 job 160597400414 | matching_nexus | 9 / 9, artifact 17910663002 | 6 |
| 51943827950 | matching_polls | 11 / 11 | 3 |
| 51943830434 | matching_dispatch | 9 / 8 | 2 |
| 51943825457 | matching_force | 7 / 7 | 1 |
| 51943837728 | matching_replication | 18 / 18 | 12 |
| 51943823178 | matching_poll_restart | 6 / 5 | 0 |
| 51943832955 | matching_stream | 8 / 8 | 0 |
| 51943835509 | matching_recovery | 10 / 10 | 0 |
| 51943840299 | matching_hosts | 9 / 8 | 0 |

The focused restart job required six empty OK returns on SIGTERM including forced grace and three Unavailable on SIGKILL per queue type per side. Direct controls passed for workflow, activity and Nexus. The default run had partial sets for those three polls and QueryWorkflow and RespondQueryTaskCompleted. Both query methods had ten OK in the dedicated query window per side and one additional successful pair on Rust in restart_history. The other partial rows were PollNexusTaskQueue in restart and hosts and PollWorkflowTaskQueue in dispatch. The combined four-field traces retain the service-error conversion limitation above. Do not infer transport failure categories from Unknown. The earlier six-field diagnostics are separate.

Behavioral checks cover the operations described in the assignment table, including real worker and owner transitions. They do not exhaust the input space. This evidence does not clear the separate initial failures in CI 51942895654 (startup reports_what_is_missing) and Cassandra 51942871426 (all-Go control attempted psql). No main promotion follows from this report.

## Paired revision `e5abe9821ec909398826fd17923bf1d006281eba`

The union of exact names on this SHA was 43/44. The dedicated legacy unload fixture comes later. These Actions runs passed.

| Selector | Run | Paired / identical status sets |
|---|---|---|
| all | 51949733764 | 13 / 9 |
| matching_describe | 51949672506 | 9 / 9 |
| matching_nexus | 51949710708 job 160618663955 | 9 / 9 |
| matching_poll_restart | 51949736945 | 6 / 5 |
| matching_force | 51949739337 | 7 / 7 |
| matching_polls | 51949741616 | 11 / 11 |
| matching_dispatch | 51949744363 | 9 / 9 |
| matching_stream | 51949746785 | 8 / 8 |
| matching_recovery | 51949748907 | 10 / 10 |
| matching_replication | 51949750998 | 18 / 18 |
| matching_hosts | 51949753144 | 9 / 8 |

Default recorded one successful query pair per side in `restart_history`. Partial sets involved AddWorkflowTask, PollNexusTaskQueue, QueryWorkflow (one Go Unknown in restart_worker) and RecordWorkerHeartbeat. Focused workflow, activity and Nexus polls each produced six graceful empty OK and three forced Unavailable per side. Background workflow poll sets differed. The hosts receipt overlay found 146 successful schedules per pairing with one receipt per success and zero duplicate successes. Go/Go, Rust/Rust, Go/Rust and Rust/Go had 7, 0, 25 and 6 retries respectively, all wire Unavailable with zero receipts. Separate eviction 51949714269 and Nexus hosts 51949717593 failed and are outside this union.

### Exact descriptor gate

Dispatch Evals `scenario=matching_coverage` with `matching_runs` set to comma-separated successful run IDs from the **same SHA as the dispatch**. Supply the all, force, polls, dispatch and replication traced runs, matching-describe and matching_combined (Nexus). Include restart, stream, recovery and hosts as additional controls. The job checks the source repository, workflow, SHA and success before reading `calls.tsv`. It compares each side to the pinned `MatchingService_ServiceDesc` and requires a shared run, window, caller, exact RPC and status for every method. Multiple occurrences cannot fill another name. A regression replaces legacy unload with a second partition unload on either or both sides and checks the exact gap. This gate measures coverage and does not require identical multiplicity or every status to match.

### Regression and complete same-revision comparison

`2a5019b33` added encoded root and child legacy unload for workflow and activity queues, checking `WasLoaded` on a hit and a repeated miss and `OnlyIfLoaded` after each transition. Run 51952735306 passed on attempt two after a concurrent dispatch canceled the build. Run 51953221613 at `7985ae9f8` passed the regression and reproduced all counts on three iterations per side, including 24 successful legacy unloads, 48 partition unloads, 48 loads and 120 descriptions. Negative control 51954549234 deliberately supplied only that trace. It failed with 8/44 and the missing names on both sides and the paired set.

**Actions 51958033352 job 160644733347 at `7b1a7a8f0216c116881b124b0b237d1f4a93074a` passed.** `TestLegacyUnloadIsDistinct` passed. The pinned Go descriptor gate reported Go 44/44, Rust 44/44 and paired 44/44, all with empty missing lists. The eleven successful inputs were describe 51955029834, combined Nexus 51955056460, default 51955477740, restart 51955480194, force 51955482539, polls 51955484811, dispatch 51955487160, stream 51955489301, recovery 51955491658, replication 51955494070 and hosts 51955496295.

The force trace included eight `ForceUnloadTaskQueue` and sixteen `ForceUnloadTaskQueuePartition` successes per side. Default recorded one successful `restart_history` query pair per side and equal query status sets. Its three poll methods and heartbeat still had differing status sets. In the force window background activity polls shared no status, while the focused polls paired elsewhere. The four host pairings each recorded 146 distinct accepted schedules without duplicate success. Wire Unavailable retries with zero receipts numbered 31, 16, 13 and 0 in Go/Go, Rust/Rust, Go/Rust and Rust/Go order. Coverage across scenarios does not establish equality of all statuses, retry counts or behavior.
