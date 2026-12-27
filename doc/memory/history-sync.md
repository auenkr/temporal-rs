# Direct History shard and activity synchronization

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` implements both unary RPCs. See `service/history/handler.go`, `history_engine.go`, `ndc/activity_state_replicator.go`, `shard/context_impl.go` and `shard/task_key_generator.go` under `go/`.

Use Actions Evals with `frontend=go history=rust matching=go worker=go iterations=1`. The baseline uses four Go services. `history_handoff` exercises default settings. `history_sync` uses a disposable copy of the embedded configuration with global namespace support enabled. Both use the existing handoff harness and direct calls before the shard reread, with peer checks for 127.0.0.1 port 7234, process and listener proofs, and `history-baseline/inventory.tsv`. The enabled probe creates a local workflow-backed activity and directly delivers passive updates. This tests the receiving RPC, not an intercluster stream, remote sender or global failover.

`SyncShardStatus` validates source, shard, timestamp and range. The Go zero time differs from Unix epoch. A local source panics inside Go and is translated to Internal by its service interceptor. Rust returns the same error before touching the clock. A remote report updates the monotonic in-memory shard clock and wakes processors even for stale reports. No clock row is persisted. Actions `52040394722` passed the Go harness build, History Clippy, and `shard::tests::context::time_of_clusters` checking clock order and empty notifications for every registered category.

`SyncActivity` rejects disabled replication before request validation. Track this as disabled-only. With replication enabled, the probe checks invalid namespace, workflow and run, missing execution success, empty history, a gap with typed RetryReplicationFailure bounds, equal heartbeat, stale heartbeat, stale stamp with higher attempt, retry and late previous attempt. Read the database mutable state after heartbeat and retry and require the next history event ID to stay fixed. Decode the PostgreSQL activity retry task, including attempt, stamp and scheduled event. The Go baseline in `52040855230` caught an incorrect fixture assumption. Both shard key generators add a millisecond then truncate to milliseconds for a future task. Only the queue key uses that adjustment, while the mutable state's scheduled time retains the input precision.

## Paired Actions evidence

Candidate `1a14a0da796a7d82456716a1bfcf542878042ca0` builds on `984748389`. Enabled run `52044128788` passed (job `160919591440`, artifact `17950645479`). Each implementation handled nine shard calls (two OK, six InvalidArgument, one Internal) and twelve activity calls (four OK, three InvalidArgument, three AlreadyExists, one Aborted, one Internal). Both persisted the heartbeat and retry attempt 2 with next event ID 6 unchanged and exactly one matching SQL retry timer. The direct comparisons check exact messages as well as codes. Divergent higher-version branches and the alternate dynamic configuration for passive writes remain untested.

Earlier enabled run `52042240556` passed both receiver probes but failed the unimplemented Worker control. The guard now admits only the three disposable database pairs, including `temporal_negative` with its corresponding visibility database. The final enabled run reached the intended Worker rejection. Earlier default run `52042247378` passed.

Default run `52044517420` on the same candidate passed (job `160920861513`, artifact `17949554095`). Both sides repeated the nine shard probes and returned the same disabled-only Unavailable message for the single activity call. The Worker negative control also passed.

## Global promotion with a Go source

Use namespace-smoke.yml with global_restore=true and history_case=activity_failover. Each Actions job gets fresh PostgreSQL global_active and global_standby databases and their visibility stores. Go runs both Frontends, Matching services, Workers and source History. Only standby History changes between activity-go and activity-receiver. Transition history is disabled for this classic replication comparison. The receiver handles SyncActivityTaskAttributes on the native Admin stream, checks shard ownership and applies the same passive update as the unary RPC before acknowledging the batch. Stale deliveries count as consumed on the stream. The unary RPC retains AlreadyExists.

Wait for all four source shards to observe fresh reader acknowledgements before starting workflows. In exploratory run 52046892284 the all-Go standby never saw the workflow, consistent with a reader starting at the end of a queue without a checkpoint. Rust received the workflow. Keep the readiness barrier on both configurations.

Two workflows use unique queues and run-specific heartbeat payloads. Hold the first activity open. Fail the second once with a 35-second backoff. Direct History database reads on ports 7234 and 8234 check heartbeat, attempt, start state, scheduled time, stamp, version, retry failure and next event 6 across promotion from namespace failover version 1 to 2. Disable cross-cluster redirection. Complete the held token on the new owner, check the resumed retry carries the heartbeat, reject superseded and replayed completions with NotFound, and require one recorded start and completion per workflow, no pending activities and next event 9.

Run 52047111101 passed both workflows but delivery timing differed. Go returned attempt 2 around one second after failure while Rust waited about 35 seconds. A pending transfer is a possible explanation. The original logs do not prove which queue task triggered delivery. Measure against persisted scheduled time and poll for extra deliveries through expiry. A bounded poll and history check cannot establish exactly-once execution of external worker side effects.

### Verified paired run

Actions 52048103588 passed at 77b0722f9afe4e93474ac92f1099f94cc554cc44. Go job 160932411410 artifact 17951263132 and Rust receiver job 160932411597 artifact 17951197316 both returned attempt 2 on the first promoted poll. The original live token completed once. The stale first attempt was rejected while attempt 2 was running. All repeated completions returned NotFound. Neither promoted queue yielded another task. The retry queue was observed through at least six seconds past its stored deadline, then the other queue for another six seconds. Both histories and promoted database states passed.

Timing remains unresolved. Go delivered 33.9615 seconds before the stored deadline and Rust 15.94 milliseconds after. Earlier readiness-gated run 52047671108 at a104a81ac returned early on both sides (within three seconds of failure). Do not infer deterministic backoff behavior from either observation. The timing value is diagnostic and does not gate the persistence and duplicate checks. The production changes also passed History and server Clippy and the focused shard test in 52047727298 before the last harness-only timing extension. Rust as initial sender, failback and transition-history replication are outside this fixture.

### Retry clock and transfer eligibility

Run namespace-smoke.yml with global_restore=true. Only standby History varies. The Go source and all peers use 6f1263af4e13f70502187053004d4680d582e043. Each job uses fresh databases. The fixture brackets the source failure RPC on the same runner and requires the persisted deadline minus 35s to fall within that window. Both databases must retain that deadline across promotion and the poll response must return it as CurrentAttemptScheduledTime. Compare StartedTime and client receipt separately. Timing relative to eligibility remains diagnostic.

Actions 52049330504 at 970e49261be83b86718320813ec09a53caecacb8 used history_case=activity_failover. The delay occurs after both cells persist attempt 2 and before promotion. Actions 52049463217 at 68c283629259646c0a4b8fc1ad11f283ed89c07a used history_case=activity_stamp, enabling system.enableActivityRetryStampIncrement on the disposable fixture and requiring a one-step stamp increase on both cells. This revision also checks unchanged stamps in default mode. The default run predates that extra assertion.

| Promotion | Standby History | Start offsets | Delivery offsets |
| --- | --- | --- | --- |
| Immediate | Go | -33.925s, -33.918s | -33.921s, -33.911s |
| Immediate | Rust | +6.71ms, +6.41ms | +12.94ms, +15.44ms |
| Delayed 12s | Go | -21.926s, -21.903s | -21.923s, -21.896s |
| Delayed 12s | Rust | +6.90ms, +6.28ms | +13.76ms, +12.58ms |
| Immediate, increment stamp | Go | +2.83ms, +3.74ms | +6.35ms, +8.68ms |
| Immediate, increment stamp | Rust | +7.60ms, +6.86ms | +13.34ms, +14.05ms |

All twelve successful observations passed heartbeat, superseded token, replay, exact history, final database and bounded duplicate checks. Immediate Rust job 160936376059 first failed before polling. Both Frontends saw version 2 but the held completion returned FailedPrecondition naming the old owner. Unchanged rerun 160949507978 passed. Keep this intermittent ownership failure separate from retry timing.

Go transfer_queue_active_task_executor.go processActivityTask and Rust engine/activity.rs prepare_activity_transfer compare version and stamp without checking ScheduledTime. The standby paths can retire the original transfer when they see attempt 1 started. After failure, attempt 2 has no start and by default retains the stamp. A surviving transfer can therefore dispatch before the retry timer. The 12s shift and the stamp intervention support this explanation. Neither traces which task reached Matching or proves why a transfer survived. Earlier Rust early delivery also rules out assuming Rust always waits. No production change is justified to force early delivery or change the pinned default. For stronger attribution trace the original transfer and retry timer by run ID at dispatch.

### Dispatch attribution

Actions 52055446161 at 708376da0932bc4a138ea0dcc7429ff2fa75589b adds history_case=activity_trace with global_restore=true. The uninstrumented activity_failover and activity_stamp controls remain available. Only the trace case edits disposable runner sources before compilation. See evals/scripts/activity-dispatch.py and rust/evals/activity-dispatch.rs. This leaves production sources and the Go pin untouched.

History sets the vector clock's clock field to the queue task ID. Go Matching preserves it in the RecordActivityTaskStarted request. M5_DISPATCH records transfer or retry at handoff. M5_STARTED records the request clock after a successful History response, along with the attempt, start and scheduled timestamps. Use the request clock, since the response clock is newly assigned. M5_WINNER joins cell, run ID, scheduled event, clock and stamp, requires a dispatch before start, and checks the source attempt 1 transfer for that same run. Task IDs alone repeat across shards and clusters.

| Control | Go job and winner | Rust job and winner |
| --- | --- | --- |
| Immediate | 160956088155 transfer 1048584, -33.939s | 160956088128 transfer 1048583, -30.923s |
| Repeat | 160956088069 transfer 1048595, -33.924s | 160956088100 retry 1048596, +7.28ms |
| Delayed | 160956087837 transfer 1048584, -21.886s | 160956088102 retry 1048597, +6.20ms |
| Delayed repeat | 160956088345 transfer 1048584, -21.912s | Ownership rejection before poll |
| Stamped | 160956088202 retry 1048586, +4.06ms | 160956088310 retry 1048596, +7.68ms |
| Stamped repeat | 160956088298 retry 1048586, +3.49ms | 160956088178 retry 1048596, +5.83ms |

Eleven of twelve jobs passed all original guards and attribution. The run remains red. Delayed repeat Rust jobs 160956088034, 160961115002 and 160962911310 each rejected the held token with FailedPrecondition naming the previous owner after Frontend promotion. All three stopped before the retry poll. These are missing observations, not timer wins. M2 owns the ownership barrier. No retries inside the fixture or deadline changes were added.

Offsets measure History start relative to the unchanged source deadline. For Rust run 01a2b5c0-336a-7692-b8f6-780a316d9afe the standby transfer dispatched 30.926301325s early with stamp 0 and Matching recorded attempt 2 from that task 30.923220091s early. This directly attributes early execution on both implementations to transfers. With stamp 1 all four starts came from retry timers. This does not determine why the original transfer survived on a particular standby or establish a stable rate of early delivery. Keep the production policy unchanged.

### Delayed traces with direct History ownership observation

Actions 52058587718 passed four jobs at 8c7e71d6a73da89abb13c678e3a62bea7e15bf68. Select global_restore=true and history_case=activity_owner_trace. This separate control adapts M2 b07327c3a. The original activity_trace still goes straight from Frontend promotion to the database checks without the ownership probe. The new control signals a nonexistent workflow on each affected shard directly through both History services. Require the former owner's typed NamespaceNotActiveFailure naming the promoted cluster and NotFound from the new owner. Only the observation repeats. The original held completion remains single-shot, followed by the deliberate replay check. The 12s delay, 35s source deadline, heartbeat, stale token, duplicate polls and final history checks are unchanged.

| Job | History | Shards | Ownership ready before deadline | Winning task at stamp 0 | Start offset | Delivery offset |
| --- | --- | --- | --- | --- | --- | --- |
| 160966083084 | Go | 4 | 21.966s | transfer 1048605 | -21.904s | -21.898s |
| 160966082859 | Rust | 4, 1 | 20.921s | transfer 1048583 | -15.815s | -15.809s |
| 160966083062 | Go repeat | 3, 4 | 21.966s | transfer 1048595 | -21.897s | -21.893s |
| 160966083067 | Rust repeat | 3 | 20.958s | retry 1048596 | +7.679ms | +14.646ms |

Before readiness, the first Rust probe in each job returned FailedPrecondition naming the old owner even though the old owner already named standby. The same probes returned NotFound about one second later. Go passed on the first observation per shard. The earlier three held-token failures in 52055446161 remain separate failed observations without attribution. This run used fresh workflows. It shows that waiting for ownership can permit single-shot completion while both transfer and timer outcomes remain possible. It cannot establish which task would have won in the three failed jobs or why a particular transfer survived.

### Ownership propagation and first supported write

Run namespace-smoke.yml with global_restore=true and history_case=activity_propagation. Actions 52061793872 passed all eight jobs on 9830e2eae2105325189a88ac4eb6635c9efbeb87. The prior 52059765970 was superseded after the verifier lacked its dispatch hooks. Exclude it. This control leaves M2's integration and the original controls alone. It installs evals/scripts/activity-propagation.py, its Go fragment and rust/evals/activity-cache.rs only in disposable builds. Go 6f1263af4e13f70502187053004d4680d582e043 supplies all peers except the swapped standby History. Both standby Histories now run alone so the cache line can be attributed to the correct process.

After the 12s delay, timestamp the promotion send and acknowledgement. From the acknowledgement observe both Frontends and direct History ownership on every affected shard concurrently, with 25ms between observations. Use M2's missing execution signal and typed rejection from the previous owner. M5_CACHE records version 2 immediately after registry publication, before callbacks, with the configured interval and Unix nanoseconds. Subtract promotion_send on the same runner. M5_PROP measures elapsed time from promotion. History below is the last affected standby shard. All ready includes the former owner. The existing database rereads precede the single held write. No failed write is retried. Intentional replay must fail. Times in milliseconds, rounded.

| Job | History | Interval | Standby Describe | Cache | History | All ready | Write sent | Write OK |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 160976423337 | Go | 1000 | 803 | 878 | 886 | 911 | 956 | 967 |
| 160976423029 | Go | 1000 | 735 | 956 | 970 | 995 | 1037 | 1043 |
| 160976423231 | Rust | 1000 | 409 | 1013 | 1025 | 1025 | 1050 | 1059 |
| 160976423265 | Rust | 1000 | 836 | 978 | 999 | 999 | 1026 | 1035 |
| 160976423180 | Go | 200 | 61 | 174 | 192 | 192 | 239 | 247 |
| 160976423361 | Go | 200 | 669 | 819 | 835 | 835 | 865 | 872 |
| 160976423364 | Rust | 200 | 190 | 366 | 373 | 373 | 392 | 398 |
| 160976423159 | Rust | 200 | 296 | 354 | 376 | 376 | 393 | 399 |

The standby Describe observation can precede History cache publication by hundreds of milliseconds. Go common/namespace/nsregistry/registry.go runPollingLoop and Rust temporal-namespace/src/registry.rs Registry::start periodically reload persistence in this fixture. With the one-second setting the observed Describe-to-cache gap was 75–604ms. At 200ms it was 58–177ms. Direct ownership followed publication within 7–23ms in all jobs, inside one observation interval. Completion took 5.8–10.9ms once sent. All original heartbeat, retry, completion, duplicate and dispatch checks passed. The earlier one-second sampling could round a short stale interval up to a full second.

This supports independent periodic cache refresh after namespace propagation as the source of the stale view. No extra Rust-only delay after publication was demonstrated. The interval intervention affects all services and the upstream replication time varies, so do not treat it as a production tuning recommendation. Describe is an observation rather than a commit timestamp. Two runs per setting cannot establish latency distributions or the earliest possible successful write. Keep the older unguarded failures separate. No production change was made.

### In-flight activity failback at default refresh

Run namespace-smoke.yml with global_restore=true and history_case=activity_failback. Actions 52068710090 passed at 68a1ceacac4fcb0ad98dc4f06d05230be8fa1f61. Go job 160998303055 used workflow run 01a2b635-04d4-76ad-a9f5-84fb2f465464. Rust job 160998303235 used 01a2b635-3a3a-72f4-9be0-54ba1a923e13. Only the original active cell's History changes (receiver-reverse). All peers including the version 2 activity source are pinned Go 6f1263af4e13f70502187053004d4680d582e043. The disposable config removes the namespace refresh override to use both implementations' two-second default. Classic replication, PostgreSQL and disabled redirection remain in effect.

Wait for native reverse reader acknowledgements. Move the global namespace from version 1 to 2, start an activity in the promoted cell, and require its heartbeat, attempt 1, started state and next event 6 on both cells. Return to the original cell at version 11 with that activity still running. On each move verify both namespace descriptions and use M2's missing execution signal on all four History shards. Before spending the token on the returning owner, send the live completion directly to the previous History. Require FailedPrecondition with typed NamespaceNotActiveFailure identifying both clusters and the namespace, then reread both pending records. The new owner must accept the original token once and reject replay with NotFound. Verify eight events including the version 2 schedule, attempt 1 start and version 11 completion with exact result and event references. Require zero pending activities and next event 9 both before and after at least twelve seconds of duplicate polling.

Earlier run 52066798092 passed the write and first history checks on both configurations but failed a final poll with too little deadline remaining. Keep two seconds of RPC allowance beyond the observation window. Neither run retries a failed completion. This checks bounded delivery and persisted completion on the returning owner. It does not cover Rust as the outgoing version 2 owner, eventual reverse completion replication, or external worker side effects.

### Inverse failback with outgoing Rust History

Select global_restore=true and history_case=activity_failback_outgoing in namespace-smoke.yml. Leave the activity-receiver job in receiver mode so that standby runs Rust History at version 2 and the original Go cell returns at version 11. The other job remains all Go. Both use the same default two-second refresh, reverse reader barrier, four-shard ownership probes, pending database reads, live old-owner rejection, one-shot completion, replay and duplicate observation as activity_failback.

In initial run 52069873118 Rust job 161002005485 reached the scheduled activity in Go but the sender repeatedly stopped on unsupported outbound non-HistoryV2 replication. The pending heartbeat check failed. The superseding dispatch cancelled the remaining control. Rust queued SyncActivity but lacked its classic stream conversion. The sender now reads the current persisted activity, skips superseded tasks and applies target filtering, and sends the version history, heartbeat, start, retry and build metadata following pinned Go raw_task_converter.go. Rust completion now checks namespace ownership before taking the workflow lease, matching Go respondactivitytaskcompleted/api.go. Do not rely on a late transaction error to identify the old owner by namespace name.

Paired run 52071694101 passed at 06d662b6c149c6834d009a280505abe0d591580c. Rust outgoing job 161007872360 used run c44a9623-9f1f-4425-9ec4-e5b20c337d2c and Go control 161007872678 used 01a2b657-d916-7a6f-9180-ee593f61a1c4. Both cells persisted the version 2 heartbeat. The previous owner rejected the live token with typed NamespaceNotActiveFailure and both pending records remained intact. Returning Go persisted one version 11 completion, rejected replay, yielded no extra delivery for at least 12 seconds and retained next event 9 with no pending activity. Formatting run 52071782987 produced 982ea8cdc23a75bc646d02b74268dfab2eed9caf. CI 52072656174 passed the check and default PostgreSQL eval jobs on that revision.

This exercises a running attempt with a heartbeat on classic replication. It does not independently verify every optional sender field, transition-history transport, eventual replication of the final completion back to Rust, or duplicate side effects beyond the observation window.
