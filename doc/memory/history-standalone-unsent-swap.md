# History transfer before Matching acceptance

The pending-swap control (`0b5ef39b4`, run `52119059598`) starts with one task already in Matching. This separate `history_standalone_unsent_swap` scenario starts with zero. Apply `04bfb24b6` and `6d04e1099` after the pending-swap fixture.

Run `52121289372`, job `161166528661`, failed its first Go → Go control. The combined error did not distinguish a missing transfer from a nonempty backlog and is not evidence against Rust. Pinned Go `client/matching/client_gen.go` rewrites the RPC queue name when picking a partition. The original prefix gate missed non-root RPC names, allowing a retry to bypass it. Both gate and verifier now use `tqid.NormalPartitionFromRpcName` and check the logical queue. The raw RPC queue and partition remain visible in logs. A single SQL snapshot reports the two Matching counts, root, node count, transfer count and timers independently; the fixture decodes shard transfers and filters by exact namespace, activity and run rather than searching serialized bytes.

Corrected run `52122591480`, job `161170678895`, artifact `17981387522`, passed both columns at `6d04e1099001eedafe9cc93887e13af965045ec9`. All six cases verified one committed start and completion after the barrier. No production change was needed. This is not evidence for an acknowledgement lost after durable acceptance.

Only this caller builds pinned Go `6f1263af4` with a disposable Matching overlay. For unique scenario queues the handler records the AddActivityTask request and returns Unavailable **before** invoking the Matching engine. This models an unaccepted transfer, not a network packet that was never sent. The first observation must match the scheduled activity, run, namespace, root and stamp. Before stopping History, decode the physical `activity.dispatch` transfer and match the logical root task by payload, versioned transition and offset. Both Matching stores must be empty for this queue.

Only after History exits does the fixture mark the replacement phase. Start the next binary, require another rejected request, repeat the empty-store and live logical task checks, and compare the entire decoded transfer including task ID. Only then release the barrier. Decode the resulting Matching row before polling. The unchanged pending-swap checks require a different History PID, unchanged Go peers, the same scheduled execution, no second poll token and exactly three committed LastAttempt changes: scheduled, started and completed with one start request ID and the original timestamp. The public result must match.

The six cases are three Go restarts and a Rust restart, Rust → Go and Go → Rust. There are no client write retry loops or extended deadlines. Server transfer retries are the behavior under test. The audit counts committed starts and completions, not physical send attempts or arbitrary future redelivery.

## Partition evidence review

Only the original unsent barrier depended on a raw Matching RPC name starting with the scenario prefix. The pending-swap fixture at `0b5ef39b4` uses `wantStoredTask` from `transfer_dispatch.go`, which searches for the UUID-bearing base name anywhere in `task_queue_id` across both `tasks` and `tasks_v2`. Pinned Go `PhysicalTaskQueueKey.PersistenceName` retains the base name for both the root and `/_sys/<base>/<partition>`; SQL `taskQueueId` embeds those bytes after the namespace UUID. Its `LastAttempt` trigger filters by business ID, not queue name. Run `52119059598` therefore remains evidence for the already-stored backlog only.

Initial pickup (`4beaafa67`, `f5505d827`), validity (`0197581e8`) and retry swap (`eea188bab`) use public polls rather than an AddActivityTask prefix gate. No result from these fixtures is invalidated by this defect. This is a source review, not a rerun or evidence of partition coverage in any specific earlier run. Corrected unsent run `52122591480` is separate.

## Combined History verification

Actions `52171828969` passed at `fa24600d0` on `wip/m2-unsent-swap`. Artifact `18000862212` confirms three Go → Go controls, Rust → Rust, Rust → Go and Go → Rust. Both History processes encountered the partition-aware gate before Matching accepted the task. The same transfer survived replacement with an empty backlog. After release, each run recorded one Matching task, one committed start and completion, the expected result and no duplicate token during observation. This does not test a lost acknowledgment after acceptance.
