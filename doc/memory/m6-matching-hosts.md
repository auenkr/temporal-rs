# Two simultaneous Matching processes

Run evals.yml with scenario `matching_hosts` and iterations 1. The first Matching host uses gRPC 7235 and membership 6935, the second 7335 and 7035. Frontend, History and Worker remain Go. Each pair gets fresh PostgreSQL databases. The Go Frontend must see two members, then one after the peer is killed. For the default zero spread, `ListTaskQueuePartitions` hashes each displayed key directly, while actual routing hashes `namespaceID:rpcName:taskType`. Query both resolvers with the latter as a synthetic root name. Check actual Frontend loads with direct `OnlyIfLoaded` probes on each process, including rejection on the non-owner.

Initial all-Go 51931808315 job 160562299964 artifact 17906317890 had estimates [10,11,18,9] then [10,0,0,0] after the peer died, even after 30 seconds. The acquired partitions can report zero. Check raw task rows before and after takeover and decode namespace, workflow, run and task IDs. Keep the initial estimate assertion and the post-takeover local ownership checks.

608360ae run 51934097248 job 160569554460 passed on the first attempt. The stored counts in partitions 0 through 3 were unchanged across SIGKILL.

| Survivor | Killed | Stored before and after | Estimate after |
|---|---|---|---|
| Go | Go | 14,13,13,8 | 14,0,13,8 |
| Rust | Rust | 14,11,14,9 | 14,0,14,0 |
| Go | Rust | 10,16,10,12 | 10,0,10,0 |
| Rust | Go | 13,10,13,12 | 13,0,13,0 |

All 192 workflows returned their own exact expected result and had one completed workflow task each. This covers normal unversioned workflow queues with a surviving root and a lost child owner. The test uses the default four partitions and does not cover spread routing, sticky queues or partitioned networks.

## Isolated force RPCs

Run `evals.yml` with `scenario=matching_force`, `iterations=1` and `matching_trace=true`. The first all-Go control (51936577040, artifact 17908227294) saw the root loaded again immediately after a successful unload at step 3. Go's root manager loads children automatically and children can contact the root. This observation alone cannot identify which caller reloaded it. The dedicated config sets one automatic read and write partition for this scenario only. Direct calls still explicitly address child 1 and root 0 on separate fresh workflow and activity queues.

At fe3a8035 run 51938655528 job 160583931329 artifact 17908817296 passed. For each of four cases both implementations reported the expected prior state on cold unload, load twice, unload twice, reload and unload. After each call a direct `OnlyIfLoaded` description required an unversioned entry while loaded and `FailedPrecondition` otherwise. Per implementation the trace recorded 12 successful ForceLoadTaskQueuePartition calls, 16 successful ForceUnloadTaskQueuePartition calls and 28 DescribeTaskQueuePartition calls (12 OK and 16 FailedPrecondition). The trace checks complement the response field assertions.

## Resolver convergence under tracing

Traced all-Go run 51937078547 artifact 17909125130 observed a child task on the non-owner despite agreement between Frontend and both Matching resolvers. Go History sends AddWorkflowTask independently. Its resolver state at dispatch was unproven. In b392ba91 the harness also waits for the latest Go History info log for Matching membership to show both addresses before dispatch and only the survivor after the kill. Keep History info logging enabled. This is an observation barrier specific to the Go History control.

Run 51939264330 at b392ba91 (job 160585835354, artifact 17909141472) passed with `scenario=matching_hosts`, `matching_trace=true`, `iterations=1`. All four pairings observed two then one Matching addresses in History. The four sets of stored partition counts in run order were [11,10,11,16], [6,16,15,11], [13,12,13,10] and [12,9,13,14]. Each retained its exact task identities after peer loss. All 192 workflows completed with the expected results. Trace checks passed for partition listing, direct and Frontend descriptions, History dispatch and Frontend polling. Resolver and poll call counts vary with timing. The passing run does not establish the precise cause of the earlier routing race.
