# Second History integration

The runtime and evaluation revision is 68ee3ba3cefa0f70068e454047a03b6a1b0c14d7, from 19f61b497 with the original notes preserved. Pinned Go is 6f1263af4e13f70502187053004d4680d582e043. Run the fixed-owner comparisons against all Go with only History replaced, one iteration, Go Frontend, Matching and Worker. Direct calls use 127.0.0.1:7234. The separate multi-cluster controls use 7234 and 8234. Keep the three PostgreSQL windows distinct. The default window includes namespace-scoped multi-operation settings. The DLQ window uses fresh database pairs with global replication enabled. The sync window enables global replication in the standard disposable pair.

## Former defaults

| Method | Owner | Evidence and limits |
| --- | --- | --- |
| SyncActivity | M5 | Enabled persisted heartbeat, retry task, gaps, duplicates and stale updates. Disabled returns Unavailable. |
| SyncShardStatus | M5 | Monotonic remote clock and processor notifications. Invalid local source matches Go Internal. |
| RebuildMutableState | M6 | Open and completed workflow replay under the run lock. |
| GenerateLastHistoryReplicationTasks | M6 | Persisted migration task checks and repeated calls. |
| SyncWorkflowState | M6 | Workflow snapshots, transition deltas and exact event bytes. Standalone CHASM and optional cache behavior outside this revision. |
| ForceDeleteWorkflowExecution | M7 | Isolated destructive SQL checks and same-ID isolation. |
| ReplicateWorkflowState | M7 | Closed snapshots, replay and stale errors. Remote history backfill, changed legacy HSM and transition conflicts remain guarded. |
| ImportWorkflowExecution | M9 | Existing runs, divergent closed runs and stale writers. Competing running executions and incompatible prefixes remain guarded. |
| GetReplicationMessages | M8 | Enabled polling and durable checkpoints. Disabled returns Unavailable. |
| InvokeStateMachineMethod | M8 | Three exact Unknown rejections from the empty remote registry and unchanged persisted state. No successful remote executor. |

Artifact 17953635461 from 52051242246 has 79 trait overrides and zero inherited defaults. The HistoryService implementation in handler.rs writes 41 async methods individually. The 38 workflow_methods! entries expand into async methods in that same implementation and delegate through api.$method. Neither count establishes successful runtime coverage. Of 24 unique successful direct methods, the enabled DLQ window repeats 12 and adds GetReplicationMessages, GetDLQReplicationMessages and GetReplicationStatus. The enabled sync inventory 17953412838 from 52051252090 adds SyncActivity. The peer inventory 17954240104 from 52051266755 adds 12 of 14 after excluding GetMutableState and GetWorkflowExecutionHistory. That yields 40 unique successes across those inventories. An override alone gives no execution evidence. Disabled GetDLQReplicationMessages is a separate Unavailable check. HistoryService CancelNexusOperation matches expected rejections only. CHASM cancellation and scheduler calls are separate services.

Job 160942558185 logged replace, retry, twice, multi-no-retry, multi-no-conversion and started on both sides. Keep the callback allowlist in the multi fixture only. The original scheduler overlay tried to compile History-only request types inside the generated SchedulerService package (52049027836). Workflow ID extraction now applies only to History. The earlier combined check 52048960779 failed Clippy. The corrected build preserves the guard against event ID overflow.

## Promotion timing

Run 52051286730 failed first on the Rust receiver in job 160942702728, artifact 17952189217. Both namespace reads returned version 2 and both database rows were correct. The original token still saw the former owner. A failed-only Actions rerun on the same revision passed in 160953345607. Go dispatched attempt 2 about 33.928 seconds before its persisted deadline. Rust returned an empty poll, a cancellation, then attempt 2 about 12.6 milliseconds after the deadline. Token and persisted state checks passed on rerun. Timing parity is unresolved. The isolated observation branch does not alter the original control.

The additional comparisons on the frozen head exercise seven more distinct successes. These are ForceDeleteWorkflowExecution, DeleteExecution and DeleteWorkflowVisibilityRecord (52051239582), ReplicateWorkflowState (52051239555), ImportWorkflowExecution across four owner combinations (52051239543), StartNexusOperation (52051269715), and StreamWorkflowReplicationMessages through direct stream replay and native delivery (52051278316). This gives 47 distinct successful methods, two rejection-only methods and 30 without successful or rejection-only evidence in this tally. Count the stream only once. This is a lower bound based on the named checks, not a claim of full parity.

The other focused successes were timed writes and chains 52051239534, archival cross-read 52051239547, restart 52051249030, History compatibility 52051246071, unhealthy 52051255070, scheduler creation 52051258352, patch 52051261814, callback 52051272559, legacy DLQ interruption and replay 52051275325, native standby restart 52051281219 and replication poll 52051283939. SchedulerService does not add to HistoryService counts.

Separate b07327c3a comparison 52054737771 passed on both implementations. The ownership probe signals a random missing workflow on each relevant shard via 7234 and 8234. Require the typed old-owner failure naming the new owner and a new-owner NotFound before the original token is used once. Go job 160953784143 checked shard 1, Rust receiver 160953783844 checked shards 2 and 4. Replay was rejected on both. Go attempt 2 arrived 33.891 seconds early and Rust 13.231 milliseconds late. The observer leaves this timing difference visible.

Global restore 52051290072 job 160942714286 verified reset gap duplicate delivery before a v2 workflow poll was canceled. Artifact 17953723883 shows the same queue smoke-c102c71a-8c11-42a1-b432-5f49a1975e18 unloaded by Go Matching for NamespaceStateChange at 04:15:07.612 UTC, the same millisecond Go Frontend reported cancellation. Poll budget and receiver guards remain unchanged.

## Final frozen result

CI 52051239063 passed, including broad PostgreSQL evaluation job
160955627758 and its eight Worker controls. Global restore 52051290072
finished green after the failed-only retry of gap-receiver in job
160960152791 at the same SHA. Thus all 22 workflows have green outcomes,
20 on first attempt. Retain the two first-attempt failures above. Neither
the stale owner nor canceled poll is resolved by a retry. Subsequent
ownership probes are separate observations, including 52058587718 where
both Rust trials saw about a second of stale ownership before completion.
