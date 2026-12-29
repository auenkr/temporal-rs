# Read-only migration listing

On `wip/dec29-8fbc44-migration-list`, apply `378b547f2` and `96e76450b` together after `b7f6fb714`. The tested commit is `96e76450bd1395d217ce45a614e1db0f3830cbab`. The reference Go revision is `6f1263af4e13f70502187053004d4680d582e043`.

## Provider contract

The worker-batch service requires an isolated global Worker namespace with a nonempty evals-migration- suffix. TEMPORAL_WORKER_MIGRATION_LIST=1 enables ListWorkflows and ShardedListWorkflows on the classic and sharded activity queues respectively, plus the default compatibility queue. TEMPORAL_WORKER_MIGRATION_COUNTS=1 remains independent. Neither binding is on by default. The read-only registry excludes migration workflows and mutation activities and rejects mixing with the full migration fixture.

Each call takes one ListWorkflowExecutionsRequest, checks the activity scope and sends one request to the existing Frontend client. It passes the query and opaque token through, uses a preemptable caller and disables cross-cluster redirection. A request must specify 1 to 1000 rows. The cap follows the pinned Go migration workflow's default. Local activities, namespace mismatches and invalid page sizes fail before the RPC. A response exceeding the requested page size fails instead of being truncated.

Execution IDs use business_id and run_id. The batcher's existing namespace division decoder supplies CHASM archetype IDs. Ordinary workflows omit the archetype for older readers. The last present close and start times are tracked independently. Empty pages have an empty execution list, null token and error, and Go zero timestamps. The caller owns pagination.

## Disposable comparison

[Actions 52456249890, job 162274075989](https://github.com/auenkr/temporal-rs/actions/runs/52456249890/job/162274075989) passed. [Artifact 18118650670](https://github.com/auenkr/temporal-rs/actions/runs/52456249890/artifacts/18118650670) contains the per-Frontend logs.

- Formatting and 22 global Worker and batcher tests passed, including mixed archetypes, malformed divisions and last-present timestamps.
- Each Frontend implementation served its own disposable PostgreSQL fixture with three completed seed workflows. The pinned Go Worker used the existing dedicated-queue namespace overlay. The driver stopped that process before starting the Rust Worker, keeping History, Matching, Frontend and the data fixed. Activity histories identified the owners, queues, scheduled and started events and exact completion payloads.
- Both methods matched on two rows, the remaining row and an empty query for each Frontend, giving twelve comparisons. Rust resumed with the original Go cursor and separately with its own cursor. Both returned the same final page. Each Frontend case also verified nonretryable rejection of sizes -1, 0 and 1001 and a different namespace.

[Initial run 52455115113](https://github.com/auenkr/temporal-rs/actions/runs/52455115113) exposed a comparison error. Independent PostgreSQL list calls stamp their tokens with different QueryTime values. The corrected fixture validates each snapshot against the test time window and compares every other cursor field and page field. Only the fixture inspects the token. The provider never rewrites it.

The integration run used both read opt-ins and dedicated queues with Go History and Matching. Separate list-only startup, default queue listing and live CHASM records were not exercised. No migration or mutation activity was started.

## List-only startup and default queue

The follow-up starts the Rust Worker with TEMPORAL_WORKER_MIGRATION_LIST=1 and TEMPORAL_WORKER_MIGRATION_COUNTS absent. The disposable Go overlay redirects its default and two dedicated pollers to the same UUID-scoped namespace. Only the Go reference routing, test driver and Actions workflow changed. No production code changed.

| Frontend | Tested commit and evidence | Result |
| --- | --- | --- |
| Rust | `0bc589883`, [job 162279682619](https://github.com/auenkr/temporal-rs/actions/runs/52457963386/job/162279682619), [artifact 18119340084](https://github.com/auenkr/temporal-rs/actions/runs/52457963386/artifacts/18119340084) | Rust lane passed. The job failed overall on the Go lane. |
| Go | `c8402c09f`, [job 162282366850](https://github.com/auenkr/temporal-rs/actions/runs/52458785619/job/162282366850), [artifact 18118702288](https://github.com/auenkr/temporal-rs/actions/runs/52458785619/artifacts/18118702288) | Targeted Go rerun passed, including 22 Rust unit tests. |

Each Frontend matched 12 Go reference pages across classic and sharded methods on their dedicated queues and default-worker-tq. Each route covered first, resumed and empty results. The fixture retained both cursor checks. Eight invalid requests per Frontend covered sizes -1, 0 and 1001 and a different namespace on dedicated and default routes.

For both count names on default-worker-tq and each on its dedicated queue, the Rust Worker returned ActivityNotRegisteredError. The fixture verified the Worker identity, linked the failed event to the scheduled and started events, and checked that supported activities included the matching list method and excluded both counts. The driver still calls Frontend's public count API directly to check seed visibility. That RPC does not dispatch a count activity.

The first Go lane returned retryable ResourceExhausted with namespace rate limit exceeded after six dedicated page comparisons. Pinned Go defaults frontend.namespaceRPS.visibility to 10. Spacing Go probes by 200 ms resolved the fixture burst without changing service limits, single-attempt policy or assertions. The Rust lane was not repeated. The final notes commit restores both Frontends for future runs. Live CHASM records remain outside this fixture.

## Live CHASM migration listing

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 supplied History, Matching and the reference Worker with the namespace routing overlay. Each Frontend used its own disposable PostgreSQL databases. The driver created three standalone activities on an unpolled queue or three schedules paused at creation through the public API. The scheduler case requires evals/config/scheduler-create.yaml for CHASM creation and routing. A read-only SQL connection verified each namespace, business ID and run ID against an actual CHASM root before and after listing. DescribeSchedule confirmed all schedules remained paused with zero actions.

- At fb726dbeb, [activity job](https://github.com/auenkr/temporal-rs/actions/runs/52460105112/job/162286676062) passed both Frontends for archetype 3332429922 (artifact 18120205650). The [scheduler job](https://github.com/auenkr/temporal-rs/actions/runs/52460105112/job/162286675564) passed Go Frontend for archetype 403648407 (artifact 18120315603). The job and run failed overall when Rust Frontend returned ResourceExhausted, namespace rate limit exceeded, after eight matched pages.
- At 57e3046ed, [Rust Frontend scheduler only](https://github.com/auenkr/temporal-rs/actions/runs/52461338456/job/162290726061) passed (artifact 18119429355) after applying the same 200 ms probe spacing used for Go. No limits, timeouts, attempts or assertions changed. Both runs passed the 22 focused Rust tests. The evidence commit restores both record types and Frontends without rerunning passing cases.

Each successful case compared 12 Go and Rust Worker pages across dedicated and default queues for classic and sharded methods, including both cursor sources, open timestamps, numeric archetypes and exact persisted identities. Eight invalid requests and four disabled count activity checks passed per case. The direct visibility count is only a driver readiness check. No response mismatch remained. This covers open records on Go History and Matching only. It does not exercise Nexus, closed CHASM records, Rust History or Matching, migration writes or production startup.

## Rust History with Go Matching

The isolated follow-up sets LIST_HISTORY=rust and keeps Go as the fixture default. It retains pinned Go 6f1263af4e13f70502187053004d4680d582e043 for Matching and the reference Worker, both Frontends, the existing Go History results above, 200 ms pacing, namespace guards and read-only list bindings. No service code changed.

At 1dce685e9 [run 52462143881](https://github.com/auenkr/temporal-rs/actions/runs/52462143881) failed on both Frontends. Rust History rejected ordinary paused schedules with "unsupported scheduler creation options". Its CreateSchedule handler in rust/crates/temporal-history/src/handler/scheduler.rs requires eval-scheduler-chain, an eval-paused- ID and an isolated hourly spec for this path. Standalone activity creation persisted three roots per Frontend but the division count remained zero.

At 41fa6b09a [run 52463680501](https://github.com/auenkr/temporal-rs/actions/runs/52463680501) failed overall. Both jobs passed 22 focused Rust tests.

- [Schedule job 162298398576](https://github.com/auenkr/temporal-rs/actions/runs/52463680501/job/162298398576), artifact 18120662525, passed with the gated fixture enabled only for schedules. Each Frontend matched 12 pinned Go Worker pages, eight invalid requests and four disabled counts. Three roots per Frontend remained intact, paused with zero actions. This does not demonstrate default paused creation.
- [Activity job 162298399018](https://github.com/auenkr/temporal-rs/actions/runs/52463680501/job/162298399018), artifact 18120778856, failed before Worker startup on each Frontend. Each StartActivityExecution run ID matched a persisted CHASM root. After the unchanged 45-second readiness window the count for division 3332429922 was 0 instead of 3. A read-only unfiltered SQL check of executions_visibility in each disposable visibility database returned zero rows. The first missing prerequisite is visibility publication for open standalone activities under Rust History. Neither Worker received a list request here. This evidence does not distinguish missing task generation from processing or persistence failures. No synthetic visibility rows were inserted.

## Standalone activity visibility fix

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 calls NewVisibilityWithData in chasm/lib/activity/activity.go. The component increments its transition counter and schedules core.visTask in chasm/visibility.go. Rust created a default Visibility node without a logical task or physical visibility queue entry. Its History executor also selected CHASM leases only for schedulers and Nexus operations.

The Rust History delta from 7304a2790 through 80f41423d persists the logical task and its queue entry with the activity mutation. It updates the projection at creation, pause, paused options changes, resume/reset and close, including conflict termination. The executor checks component identity, logical task reference and transition count before mapping custom attributes, numeric division, activity type, API status, task queue and execution time. It uses the existing visibility manager after releasing the lease. No synthetic rows, quota changes, deadline changes or Worker write bindings were introduced.

- At 33c26adcf [Rust History job 162305356178](https://github.com/auenkr/temporal-rs/actions/runs/52465794570/job/162305356178), artifact 18122147351, passed 15 focused History tests including stale open task rejection after closure, and 22 Worker tests. Both Go and Rust Frontends passed 12 Go versus Rust migration pages each, eight invalid request guards and four disabled counts with Go Matching. Public ListActivityExecutions returned all three unpolled records by activity type. The driver terminated one exact run and requested cancellation of another. Both Frontends returned one running, one terminated and one canceled with matching IDs, queue and close-time presence.
- The same run failed overall on the new pinned Go lifecycle control. Go schedule and execution timestamps differed by 16 and 15 microseconds respectively. Rust had passed exact equality on each read. At 80f41423d [Go control job 162311807525](https://github.com/auenkr/temporal-rs/actions/runs/52467762365/job/162311807525), artifact 18121568407, passed both Frontends checking ordered timestamps that stay stable across closure. Only the Go control was rerun. The Rust source in 80f41423d matches the runner-formatted blobs tested in the first run. The notes commit restores both lanes and formatting checks.

The fixture used disposable PostgreSQL, UUID namespaces, 45-second visibility waits and 200 ms Worker probe pacing. The pinned Go control skipped previously covered migration pages. The revised cross-read timestamp assertion has only run on Go History. Live tests cover immediate creation, cancellation and termination, not every retry or pause transition, replication, owner replacement or backfill of previously missing rows. Integration can take the four Rust History files without the isolated workflow trigger.

## Standalone visibility across History replacement

[Run 52468647356](https://github.com/auenkr/temporal-rs/actions/runs/52468647356) tested 311e23695 against pinned Go 6f1263af4e13f70502187053004d4680d582e043. Both Frontends passed in each direction with Go Matching.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52468647356/job/162314712457), artifact 18123286670.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52468647356/job/162314712949), artifact 18123695461.

Each case kept the original Frontend and Matching PIDs and reused its own PostgreSQL execution and visibility databases. SwapHistory stopped the first History, waited for membership departure and verified the replacement executable. The fixture checked a different History PID. Three unpolled activities were visible before replacement and listed again immediately after takeover, before creating three more. The new owner terminated one and canceled another in each group, leaving one running per group. Each read checked the exact ID/run set and statuses. Both directions used the same ordered schedule and execution timestamps, stable across reads, and required close time only for closed records with close no earlier than execution. All six CHASM roots retained their run IDs and the namespace stayed registered. Visibility checks retained the 45-second deadline.

No service changes, migration Worker calls, direct visibility writes or backfill. This covers graceful replacement with already visible open records and subsequent updates. It does not prove recovery of queued unpublished writes, abrupt process loss, records closed before replacement, or repair of rows missing before the fix.

## Crash before first standalone visibility publication

[Actions run 52470500213](https://github.com/auenkr/temporal-rs/actions/runs/52470500213) passed at 3a466a5b2 with Go pinned to 6f1263af4e13f70502187053004d4680d582e043. Each direction ran once per Frontend with Go Matching.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52470500213/job/162320742001), artifact 18124016062.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52470500213/job/162320741580), artifact 18122949643.

The fixture installed a BEFORE INSERT OR UPDATE trigger only in each disposable visibility database. It advanced a sequence and raised SQLSTATE 55P03. The sequence survives rollback, proving at least one source publication attempt. Three public StartActivityExecution calls created real roots on an unpolled queue. The probe decoded persistence.VisibilityTaskInfo from visibility_tasks and checked namespace, business and run IDs, row task ID, CHASM type, activity archetype, core.visTask, Visibility path and positive transition count. Each run had one pending task. IDs can repeat across shards, so the probe keys by run. SQL showed zero visibility rows and the public division count was zero. CrashService killed and reaped History. With no owner, the same three run/task pairs remained and SQL still showed zero rows.

The probe removed only the rejecting trigger, waited for membership departure and launched the opposite History binary on the same databases with unchanged Frontend and Matching PIDs. Within the original 45-second visibility wait each successor published all three running records. ListActivityExecutions matched the exact business/run set and each SQL _version matched its original task ID. A separate AFTER INSERT OR UPDATE sequence recorded exactly three row changes at the first check and five seconds later. This proves one observed publication per record during that window. It does not count failed attempts or no-op retries, establish indefinite exactly-once delivery, or test loss between commit and queue acknowledgement. No synthetic records, backfill, service edits or migration Worker calls.

## Crash with terminal visibility updates pending

[Actions run 52472268669](https://github.com/auenkr/temporal-rs/actions/runs/52472268669) passed at a0dd2dc99 with Go pinned to 6f1263af4e13f70502187053004d4680d582e043 and Go Matching. Both Frontends passed each direction.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52472268669/job/162326533573), artifact 18124048453.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52472268669/job/162326533841), artifact 18125375536.

LIST_PENDING_TERMINAL=1 publishes three real unpolled activities before installing the disposable rejection trigger. The driver records their running versions and ordered schedule and execution timestamps. It requests cancellation and termination for separate exact runs, leaving the third untouched. Source DescribeActivityExecution confirmed Canceled, Terminated and Running while ListActivityExecutions still showed three running records. The fixture observed at least one rejected write. It decoded two distinct run/task pairs newer than their respective published versions with core.visTask transition counts above one. Older queue entries at or below the published version can still await cleanup. Both before and after killing and reaping the source, the two pending pairs matched, all three initial versions remained and no row had a close time.

After removing the barrier, the opposite History binary reused the databases. Both closed rows appeared within the unchanged 45-second wait. The list matched all original identities, exact terminal outcomes and stable timestamps. Close times were ordered after or equal to execution times. Each terminal row version equaled its pending task ID, and the running control retained its original version. The AFTER trigger counted exactly two row changes at first verification and again five seconds later. This measures observed changes, not delivery attempts or indefinite deduplication. No synthetic tasks, visibility inserts, backfill or service changes. Crash after a committed terminal write but before queue acknowledgement remains outside this test.

## Terminal visibility committed before History queue acknowledgement

[Actions run 52473868700](https://github.com/auenkr/temporal-rs/actions/runs/52473868700) passed at 43a7732e8. Both Frontends passed both directions on isolated PostgreSQL with Go Matching. Pinned Go was 6f1263af4e13f70502187053004d4680d582e043.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52473868700/job/162331763120), artifact 18123499902. Source and successor PIDs were 29368 to 29536 on Go Frontend and 29774 to 29942 on Rust Frontend.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52473868700/job/162331763575), artifact 18124153665. PIDs were 28670 to 28842 and 29063 to 29247 respectively.

LIST_VISIBILITY_PREACK=1 with LIST_PENDING_TERMINAL=1 uses a Go build overlay and a Rust hook inserted only in the disposable Actions checkout. The source executor records PID, run and task ID after its terminal visibility manager call succeeds and then blocks before returning success to the queue. The successor records the same identifiers after its own successful call and returns normally. Neither the presence of a queue row alone nor an unchanged final list was taken as proof of replay.

The driver published three real unpolled activities. It removed the rejection trigger before requesting cancellation and termination, leaving an AFTER INSERT OR UPDATE counter. While both source calls were held, independent SQL and public reads confirmed two terminal rows at their matching durable task versions and one open control. Both newer core.visTask entries survived killing and reaping the source. The opposite binary reported success for both original run/task pairs. All three complete SQL row snapshots matched before the crash, without an owner, after replay and five seconds later. The counter stayed at two changes, including the original two terminal writes. Public outcomes, stable times, versions and the open control also matched.

This demonstrates idempotent equal-version replay for these operations in the observed window. It does not establish exactly-once queue delivery, final acknowledgement checkpoint persistence, queue row cleanup or indefinite behavior. The hooks instrument disposable builds only. No service source changes in the branch, synthetic records, backfill or manual task replay.

## Persisted visibility checkpoint and natural cleanup after replay

[Run 52475592256](https://github.com/auenkr/temporal-rs/actions/runs/52475592256) passed at 49fe8f7bf. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. Each case replayed a cancellation and termination after killing the source between commit and acknowledgement. Go Matching stayed in place. The Go control uses the same instrumented Go binary on both sides, with the successor released by a fixture file created after the old PID was reaped.

| History replacement | Frontend | Last tracked row gone | Both durably acknowledged | Job and artifact |
| --- | --- | --- | --- | --- |
| Go to Go | Go | 21s | 5m27s | [162337418417](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337418417) / 18126635684 |
| Go to Rust | Go | 19s | 5m18s | [162337417954](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337417954) / 18126139146 |
| Go to Rust | Rust | 22s | 5m21s | [162337417954](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337417954) / 18126139146 |
| Rust to Go | Go | 25s | 5m23s | [162337418324](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337418324) / 18126781253 |
| Rust to Go | Rust | 19s | 5m24s | [162337418324](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337418324) / 18126781253 |

LIST_CHECKPOINT_TARGET selects read-only observation. Both observer connections set default_transaction_read_only=on. No fixture triggers, sequences, synthetic deletes, queue writes, backfill or tuning of checkpoint intervals. A single SELECT per task reads persisted shards.data and checks visibility_tasks by shard_id and task_id. The driver reconstructs the actual CHASM task from its durable protobuf and uses pinned Go queues.IsTaskAcked on category 4, including reader scopes. Before takeover both tasks were present and unacknowledged in every case. After successor replay all ten tasks were absent and acknowledged at exclusive high watermark 2097152. Complete visibility snapshots including xmin and ctid were unchanged through final observation.

Pinned Go queue_base.go runs range completion before updating queue state. Shard persistence can lag queue cleanup by minutes. Never infer durable acknowledgement solely from row absence. Times are one-second samples starting after the five-second replay check, not performance guarantees. The observer allowed seven minutes separately from the existing 45-second RPC checks to cover the default five-minute shard update minimum. This checks the two exact terminal tasks per case, not unrelated queue contents or another restart after checkpoint.

## Second crash after natural cleanup and before durable acknowledgement

[Run 52478846657](https://github.com/auenkr/temporal-rs/actions/runs/52478846657) passed at d4b9efa14 against Go 6f1263af4e13f70502187053004d4680d582e043. Each sequence names the original History, the replaying owner and the restarted owner. Matching stayed Go. The Frontend and Matching PIDs and both databases stayed fixed.

| History sequence | Frontend | Removed but unacknowledged at second crash | Final acknowledgement observed after restart | Job and artifact |
| --- | --- | --- | --- | --- |
| Go → Go → Go | Go | 1 of 2 | 22s | [162348112521](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348112521) / 18126198305 |
| Go → Rust → Rust | Go | 1 of 2 | 23s | [162348112565](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348112565) / 18126803109 |
| Go → Rust → Rust | Rust | 2 of 2 | 5m25s | [162348112565](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348112565) / 18126803109 |
| Rust → Go → Go | Go | 2 of 2 | 22s | [162348111973](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348111973) / 18127721611 |
| Rust → Go → Go | Rust | 1 of 2 | 23s | [162348111973](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348111973) / 18127721611 |

LIST_RESTART_AFTER_CLEANUP=1 samples the two exact shard/task pairs every 250 ms after the first replay check. The second kill requires both rows absent and at least one persisted queue state still unacknowledged according to pinned Go IsTaskAcked. A second read with the process reaped confirmed that condition for all seven qualifying tasks. Three other tasks had already checkpointed. No timing guess, queue tuning, synthetic writes, triggers, deletes or backfill were used.

The third PID verified the original running, canceled and terminated outcomes through DescribeActivityExecution and ListActivityExecutions and retained all three CHASM root IDs. The full visibility snapshots including xmin and ctid matched across both crashes and at the final checkpoint. No third-process success markers appeared for the tracked terminal tasks. All ten tasks remained absent and durably acknowledged at final observation. No lost or duplicate visibility changes were observed. The times above are one-second samples from the start of final checkpoint observation after recovery checks. A single run per case cannot establish timing equivalence or rule out unobserved failed attempts.

## Why durable visibility acknowledgement appeared at 22s or 5m25s

**Finding.** The observed variation is consistent with the default shard save cadence shared by pinned Go and Rust. Neither retained run shows a Rust-specific failure to acknowledge, extra visibility changes or a five-minute replay delay. The exact first writer on each shard was not captured. The timing mechanism below is supported by the code and observations, not a trace of that writer.

### Aligning the clocks

[Second-crash run 52478846657](https://github.com/auenkr/temporal-rs/actions/runs/52478846657) used d4b9efa14 and Go 6f1263af4e13f70502187053004d4680d582e043. The retained test.log files time the final SQL observation loop, which starts after History readiness, Describe and list checks. The queue tasks were already gone before this restart. The timer measures when persisted state satisfied pinned Go queues.IsTaskAcked. The fixture reports high=0 for an absent queue state or missing watermark as well as a zero one. It does not expose the in-memory cursor.

The following UTC times pair the third process's Acquired shard log in 05-history-*.log with timestamped Actions output for checkpoint elapsed=0s and the first positive sample. Each example starts with a removed, unacknowledged task and ends at exclusive high watermark 3145728. Times are rounded to milliseconds.

| Final History / Frontend / shard | Acquired | Observation began | First positive sample | Since acquisition |
| --- | --- | --- | --- | --- |
| Go control / Go / 3 | 08:13:48.400 | 08:13:53.745 | 08:14:15.746 | 27.35s |
| Rust / Go / 2 | 08:15:36.402 | 08:15:41.821 | 08:16:04.822 | 28.42s |
| Rust / Rust / 1 | 08:16:55.257 | 08:17:00.452 | 08:22:24.453 | 329.20s |
| Rust / Rust / 2 | 08:16:55.238 | 08:17:00.452 | 08:22:25.452 | 330.21s |

Sources are [Go control](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348112521) artifact 18126198305 and [Rust successor](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348112565) artifact 18126803109. The [Go successor](https://github.com/auenkr/temporal-rs/actions/runs/52478846657/job/162348111973) artifact 18127721611 also shows 22s and 23s with different Frontends. Sampling is once per second. Acquisition approximates queue startup and Actions output timestamps include log transport. Neither Rust final-process log reports a checkpoint failure. Some Go startup logs report transient reader errors with shard status unknown, including transfer and outbound on control shard 1. These do not establish a visibility checkpoint failure on the slow Rust shards.

Two observations from [the prior run at 49fe8f7bf](https://github.com/auenkr/temporal-rs/actions/runs/52475592256) help distinguish language from cadence. Service sources and fixture configuration were unchanged, but this run did not crash the replaying owner a second time.

- [Go control](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337418417), artifact 18126635684, removed both rows at 21s and first exposed durable acknowledgement at 5m27s.
- [One Rust owner with Go Frontend](https://github.com/auenkr/temporal-rs/actions/runs/52475592256/job/162337417954), artifact 18126139146, showed both patterns. Shard 3 was clean and acknowledged at 16s. Shard 1 was clean at 19s and acknowledged at 5m18s. The same process and Frontend therefore supported both timings.

### Checkpoint versus shard persistence

1. Go common/dynamicconfig/constants.go and service/history/visibility_queue_factory.go and Rust crates/temporal-dynamicconfig/src/keys.rs and crates/temporal-server/src/services/history/queues.rs select 30s with 0.15 jitter. Go common/backoff/jitter.go and Rust crates/temporal-common/src/backoff.rs sample about 25.5–34.5s. The first SQL sample began about 5.2–5.4s after acquisition, so 22–23s on that clock fits the first checkpoint.
2. Go service/history/queues/queue_base.go (checkpoint, updateQueueState) and Rust crates/temporal-history/src/queues/queue.rs (checkpoint) shrink reader scopes, range-complete eligible rows, then set queue state. Cleanup can precede database persistence of the cursor. Rust queues/service.rs can checkpoint earlier under a full queue, while Go has queue monitor actions. No evidence implicates either pressure path in this small fixture.
3. Go service/history/shard/context_impl.go (SetQueueState, updateShardInfo and lastUpdated initialization) and Rust crates/temporal-history/src/shard/context.rs (last_updated and set_queue_state) and shard/info.rs (update_info) mutate in-memory state before checking the shared per-shard save threshold. Both initialize the last-save clock to now minus five minutes plus ten seconds. A first save is eligible after ten seconds, without a guaranteed write at ten seconds. Thereafter a call can save once five minutes have passed or 1,000 tasks have completed across queues. The saving call snapshots the shard's queue states together.
4. If visibility provides the first eligible update, its cursor can appear immediately. If another queue saves first, that snapshot can lack the new visibility cursor. Subsequent visibility checkpoints can succeed in memory until a later eligible shard save includes the cursor. A first save near 30s plus 300s fits the 329–330s observations. This is an eligibility rule, not a 330s upper bound. The logs omit per-category save order, lastUpdated and completed-task counts. They cannot prove which category won, or the exact time of the first in-memory acknowledgement.

No discrepancy in the relevant defaults, ordering or persistence threshold warrants a service change here. To distinguish a future missed checkpoint from routine deferral, capture per-shard save timestamps, queue category, cursor and completion count at the skip/write decision alongside the existing SQL samples. This investigation used retained artifacts and source inspection only. No new workloads, tuning or service changes.

## Ordinary paused hourly schedule IDs in isolated namespaces

The first rejection in [52462143881](https://github.com/auenkr/temporal-rs/actions/runs/52462143881) was Rust History handler/scheduler.rs, before shard reservation. Pinned Go 6f1263af4e13f70502187053004d4680d582e043 chasm/lib/scheduler/handler.go passes the schedule ID directly to StartExecution. Rust accepted only active::fresh or the eval-scheduler-chain path with an eval-paused- ID. The existing can_migrate initializer accepts an inert paused schedule. For public creation it uses a fresh log, attaches the request ID and creates a visibility component. The paused generator computes future times without buffering starts.

The new temporal-history/eval-paused-create feature is off by default and independent of eval-scheduler-chain. It admits ordinary IDs for paused, unlimited, phase-zero hourly schedules with default policies and a named workflow, type and task queue, without a versioning override. The namespace must be evals-migration- followed by a canonical non-nil UUID. The engine checks the supplied name against the resolved namespace ID before reservation. Existing active-cluster, request ID, patch, memo and search attribute checks remain. No activation, trigger, dispatch, registration or production default changes. The legacy eval-paused- path remains separate.

[Actions run 52482232456](https://github.com/auenkr/temporal-rs/actions/runs/52482232456) passed on 814a48431 with Go Matching, disposable PostgreSQL and both Frontends. The Rust job used the new feature without eval-scheduler-chain. The Go control ran the History unit guard test without the new feature, the Rust job with it.

- [Pinned Go History](https://github.com/auenkr/temporal-rs/actions/runs/52482232456/job/162359405509), artifact 18127634094.
- [Rust History](https://github.com/auenkr/temporal-rs/actions/runs/52482232456/job/162359405086), artifact 18128413489.

All four cases created three UUID schedules without the old prefix. Same-request replay returned token 1 and the same persisted run. A new request ID produced AlreadyExists with the exact ID. Describe returned paused state, default Skip and 365-day catchup, ten UTC hourly boundaries, positive size, no running workflows and zero actions. SQL found zero target executions. Each case compared 12 pinned Go and Rust migration Worker pages with eight invalid requests and four disabled-count checks. History guard tests rejected invalid namespaces, active state, limited actions, non-hourly intervals and missing actions. The evidence commit retains the runner-formatted engine blob 7125abd and switches formatting to check-only.

Scope is the isolated CHASM creation rollout with sentinels disabled. This does not establish default production creation, V1 sentinel conflict parity, activation, arbitrary specs, request metadata or restart coverage for the new IDs. The manifest path also automatically triggered unrelated History import run 52482232484. It is not evidence for this result.

## Ordinary paused schedule continuity across History replacement

[Run 52484397756](https://github.com/auenkr/temporal-rs/actions/runs/52484397756) passed at 23b74d7af with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Both Frontends passed both directions. Go Matching and the Frontend kept their PIDs. Only History was gracefully replaced on the same disposable PostgreSQL databases. The fixture verified source binaries, replacement executable and changed History PID.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52484397756/job/162366647528), artifact 18129234357, replacement PIDs 28187 and 28492.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52484397756/job/162366647952), artifact 18128208974, replacement PIDs 28029 and 28361.

Each case created three ordinary UUID schedules in a fresh evals-migration-UUID namespace. Before and after takeover, Describe preceded replay. Reusing the original request returned the same little-endian token 1. A different request ID returned AlreadyExists with the exact schedule ID. A second Describe after the conflict matched the original protobuf. Only the physical StateSizeBytes estimate was normalized after requiring a positive value. All 12 persisted root/run identities stayed stable. The schedules remained paused with ten hourly times, zero actions, no running workflows and no target executions in SQL. No stale connection retry was logged. The first replacement Describe alone allowed up to eight seconds for a refused local History connection.

Rust used only temporal-history/eval-paused-create for this scenario. No scheduler-chain feature, migration Worker, activation or production defaults changed. This verifies graceful replacement of the bounded hourly shape, not abrupt loss, active schedules or V1 sentinel conflicts.

### Incidental History import formatting failure

The manifest edit triggered [52482232484](https://github.com/auenkr/temporal-rs/actions/runs/52482232484) at 814a48431. The import test step passed in all four jobs. The only failed step was cargo fmt -p temporal-history --check in [Go to Go](https://github.com/auenkr/temporal-rs/actions/runs/52482232484/job/162359404983). Every reported hunk was in the newly added paused_create helper or its tests in src/engine/scheduler.rs. This was a formatting regression in that commit. No pre-existing formatting failure or functional import regression was demonstrated.

Commit e208eea7f had already applied the Actions formatter output (scheduler blob 7125abd1d3f6adfe4497be749dc713875109bd20). The handoff changed no Rust files. [Focused check 52500967531](https://github.com/auenkr/temporal-rs/actions/runs/52500967531/job/162422494898) passed the same crate-wide command at fb6f2097 on the isolated formatting branch, verifying Rust tree 1ec552f7e1c754a594f3cf5ec953e6de55fb5c2d shared by e208eea7f and 23b74d7af. No import workload was repeated. The original run remains failed and verify-import skipped. The focused check does not qualify as an aggregate import verification.

## Ordinary paused schedules after abrupt History loss

[Run 52501596415](https://github.com/auenkr/temporal-rs/actions/runs/52501596415) passed on 151a8c470 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Both Frontends passed each direction with unchanged Frontend and Go Matching processes.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52501596415/job/162424620287), artifact 18136114927, successor PIDs 28044 and 28449.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52501596415/job/162424619926), artifact 18136981233, successor PIDs 29024 and 29486.

LIST_PAUSED_CRASH=1 kills and reaps the source after the original Create, Describe, replay and conflict checks. Before launching the replacement, read-only PostgreSQL connections verified one unchanged run per schedule, decoded the root SchedulerState, checked namespace and schedule identities, conflict token 1, paused state, original action and creation time, no closed or sentinel state, no running workflows, zero actions and no target execution. All twelve ordinary schedule IDs passed. The successor read each schedule before replay and matched the original Describe protobuf except for the positive physical size estimate. Same-request replay returned the original token, a different request ID returned the exact AlreadyExists conflict, and a final read and SQL inspection found no changes or targets. No stale connection retries were logged.

The fixture retained the default-off eval-paused-create feature, isolated UUID namespace checks and paused hourly shape. No activation, workflow targets, production edits or database repair. The kill followed successful creation and visibility publication. Loss during the initial create transaction or reply is outside this test.

### Corrected-tree aggregate History import verification

[Run 52501447509](https://github.com/auenkr/temporal-rs/actions/runs/52501447509) passed at f3952a9ce3abf4c9f90847015f920472d36a8448 on wip/dec29-8fbc44-paused-import. The isolated branch added only a Rust tree identity assertion before the existing verifier. Rust tree 1ec552f7e1c754a594f3cf5ec953e6de55fb5c2d matches e208eea7f, 23b74d7af and 151a8c470. No equivalent successful import verifier existed on this corrected tree. The four earlier archives from 52482232484 belonged to a failed attempt at a different revision. The verifier requires matching revision and successful matrix jobs in one producer run, so the import workflow ran once without pooling or relabeling old outputs.

All four import jobs passed, including the Go/Go crate formatting step. [verify-import 162439210647](https://github.com/auenkr/temporal-rs/actions/runs/52501447509/job/162439210647) accepted ImportWorkflowExecution and ReplicateEventsV2 and rejected the incomplete, peer, listener, process identity, binary, transcript and revision mutations. [Supplement 18137637497](https://github.com/auenkr/temporal-rs/actions/runs/52501447509/artifacts/18137637497) covers Go/Go 18137582317, Go/Rust 18137797175, Rust/Go 18137732218 and Rust/Rust 18138730337. This closes the evidence gap on the corrected tree. The original failed run remains unchanged. The branch-specific tree assertion is not an integration dependency.

## Paused schedules before first visibility publication

[Run 52506672697](https://github.com/auenkr/temporal-rs/actions/runs/52506672697) passed on ede2aa11eb9add3321482eedec7fcc360400c229 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Each direction used Go and Rust Frontends separately with unchanged Go Matching.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52506672697/job/162441891353), artifact 18138417942.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52506672697/job/162441891053), artifact 18138982586.

LIST_PAUSED_PENDING requires abrupt loss, GitHub Actions, the disposable database names and the existing ordinary paused fixture. A temporary fixture trigger rejected every visibility insert or update with SQLSTATE 55P03. A sequence proved at least one write attempt per fixture despite rollback. After killing and reaping History, each fixture had zero visibility rows and durable scheduler.scheduler core.visTask records matching all three original runs. The fixture removed the trigger before starting the other History binary. Public counts reached three and SQL showed one open row per original schedule and run.

All twelve roots stayed paused with token 1 and zero targets. Describe remained stable apart from physical size, identical Create replay preserved the token and a new request ID returned the expected AlreadyExists. This covers loss after Create succeeds while publication is blocked. It does not cover loss during Create or establish the number of internal retries. No activation, synthetic rows, backfill or production changes. The isolated workflow trigger is branch-specific.

## Paused schedule replay after visibility commit and before acknowledgement

[Run 52508452974](https://github.com/auenkr/temporal-rs/actions/runs/52508452974) passed on a412bf08190af6c7878810df74187badf586cbfa with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Both Frontends passed each direction with unchanged Go Matching.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52508452974/job/162447814487), artifact 18139257745.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52508452974/job/162447814823), artifact 18139911977.

LIST_PAUSED_PREACK uses an Actions-only Go overlay and Rust checkout instrumentation to hold the source after the CHASM visibility upsert returns success. The observer matched each open row's version to its scheduler visibility task and a PID, run and task marker. With History killed and reaped, all twelve tasks remained present with no persisted acknowledgement (reported high watermark 0). The other binary returned success for the same tasks under its own PID. Task IDs repeat across shards, so run identity matters.

All four fixtures retained exactly three rows with identical complete contents, xmin and ctid after replay and again after the public API checks. No duplicate publication or physical rewrite was observed. All twelve schedules remained paused with token 1, stable Describe, successful same-request replay, exact AlreadyExists conflicts and zero targets. Both database observers were read-only. No triggers, activation, production hooks or backfill. This checks replay through the final API assertions, without measuring eventual queue cleanup or counting internal attempts.

## Eventual paused visibility checkpoint and removal

[Run 52510089678](https://github.com/auenkr/temporal-rs/actions/runs/52510089678) passed on 4e1f92d5745cc28ce8001acab053c09c28a469a1 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Both Frontends passed against unchanged Go Matching in each direction.

- [Go to Rust History](https://github.com/auenkr/temporal-rs/actions/runs/52510089678/job/162453405935), artifact 18140358857. Removal observed at 21–28s and durable acknowledgement at 5m22s–5m32s.
- [Rust to Go History](https://github.com/auenkr/temporal-rs/actions/runs/52510089678/job/162453405398), artifact 18139524187. Removal observed at 24–25s and durable acknowledgement at 5m24s–5m28s.

LIST_PAUSED_CHECKPOINT starts a separate seven-minute read-only observation after successful replay and API assertions. Once per second, one SQL statement per task reads the persisted shard and tests queue row presence by shard and task ID. Pinned Go queues.IsTaskAcked evaluates the visibility queue state for the original CHASM task. All twelve went from present and unacknowledged to absent and unacknowledged before reaching absent and acknowledged. Row removal alone would have reported completion about five minutes early.

At completion the successor PID, original schedule runs and three visibility rows per fixture (including xmin and ctid) were unchanged, with zero target executions. Token 1 and paused Describe were checked during replay. Times are rounded from observation start, not crash timestamps or service guarantees. This run did not restart History again during the gap. Only the outer test budget was extended for observation. No RPC deadline changes, queue tuning, activation or manual database changes.

## Second paused History crash after natural cleanup

Four individual fixtures passed across three revisions. The first two aggregate runs failed. Keep the individual fixture logs and the limitations below together.

- [52513774744](https://github.com/auenkr/temporal-rs/actions/runs/52513774744) at 5e142f60f. Go to Rust with Go Frontend passed in job 162465733637 (artifact 18140779825). Rust to Go with Rust Frontend passed in job 162465733236 (artifact 18141449922). Both jobs also contained a failed case.
- [52516869268](https://github.com/auenkr/temporal-rs/actions/runs/52516869268) at 923eec281 changed only the selected Frontends. Rust to Go with Go Frontend passed in job 162476158247 (artifact 18144320303). Go to Rust with Rust Frontend missed the gap in job 162476157657 (artifact 18142697882).
- [52519294991](https://github.com/auenkr/temporal-rs/actions/runs/52519294991) at 87f04433c passed Go to Rust with Rust Frontend, job 162484352548 (artifact 18144710883). LIST_PAUSED_ONE_SHARD selected ordinary UUIDs sharing the first ID's shard using pinned Go WorkflowIDToHistoryShard. SQL confirmed shard 3 for all three. This last isolated workflow selects only this case.

LIST_PAUSED_SECOND_CRASH waits for all three replayed tasks to disappear naturally while still unacknowledged, kills the successor and repeats both checks with no History process. It restarts the same implementation with a fresh verified PID, leaving Frontend and Go Matching unchanged. All twelve successful observations had absent tasks and an unpersisted ACK at the second crash. After restart, Describe retained the original paused state, token 1 and zero actions. Final persisted ACKs appeared 24s to 5m44s after observation began. Queue rows stayed absent at the final check. The original runs and full visibility rows including xmin and ctid were unchanged and no target executions existed. Read-only database observation, no timing changes, activation or manual cleanup.

Two attempts saw only two tasks still unacknowledged after all three rows disappeared (Rust to Go with Go Frontend in 52513774744 and Go to Rust with Rust Frontend in 52516869268). The fixture stopped before the second crash. Independent shard checkpoints can leave no common interval. In 52513774744 Go to Rust with Rust Frontend reached final ACK but failed the strict row comparison across noon UTC. Rows created at 11:58:39 advanced the next scheduled time from 12:00 to 13:00 and versions from 1048577/1048578 to 3145730. This is consistent with an hourly scheduler refresh. The snapshot alone cannot assign causality or prove unchanged rows across an hourly boundary. The successful repeat covers a single shard within an hour. No assertions were relaxed.

## Attribution of the hourly visibility change

The noon change is consistent with the normal paused generator tick. A crash is unnecessary to reproduce it. The failed strict comparison in [52513774744](https://github.com/auenkr/temporal-rs/actions/runs/52513774744/job/162465733637) remains failed.

Retained artifact 18140779825, Rust Frontend fixture, shows Go PID 32223 and first Rust PID 32415 returning success for the same three original run/task pairs (1048577 or 1048578). After removal the next Rust PID 32851 recorded only new task 3145730 for each of the three runs on distinct shards 1, 3 and 4. The original tasks were absent, eventually acknowledged with high watermark 3145731. The final row versions matched those new markers. TemporalDatetime01 moved from 12:00 to 13:00 UTC with changed memo. There is no marker for PID 32851 reapplying an original ID. The marker files identify successful calls but do not trace the enqueue cause or count every attempt.

Pinned Go generator_tasks.go advances the paused generator watermark and future times without buffering starts. Rust temporal-chasm scheduler/generator.rs similarly computes ten future times and rearms the next generator task. A stable token does not imply a static list projection.

[Paired uninterrupted run 52521388979](https://github.com/auenkr/temporal-rs/actions/runs/52521388979) passed at 031d95b49e0d282de549346c2408f8b688b80603 on 2026-12-29. Both disposable fixtures used Rust Frontend and Go Matching with PID checks, read-only SQL, no overlay, crash hook, clock adjustment, activation or queue tuning.

- [Pinned Go History](https://github.com/auenkr/temporal-rs/actions/runs/52521388979/job/162491435223), revision 6f1263af4e13f70502187053004d4680d582e043, PID 40189, artifact 18146513086.
- [Rust History](https://github.com/auenkr/temporal-rs/actions/runs/52521388979/job/162491434894), PID 40123, artifact 18145844525, default-off eval-paused-create only.

All six sampled rows matched their initial version, next time, xmin and memo five seconds before 13:00 UTC. At 13:00:00.289–.359 UTC the logs confirmed newer versions, changed xmin and memo, the next time advancing to 14:00 and all ten Describe times moving forward one hour. The same schedule and run, creation time, paused state, token 1, zero actions, no running workflows, zero target executions and three visible schedules per fixture were preserved. These are observation times, not commit latency measurements.

Keep physical row equality checks within a single interval. Across a scheduled tick, distinguish successful replay of an old task from fresh publication with a newer version and advanced future times. The control establishes that both implementations refresh without a restart. It cannot exclude an additional transient write in the historical crash run or establish behavior for active schedules.

## Second crash followed by a real hourly refresh

Manual branch wip/dec29-8fbc44-paused-boundary-manual at c62b9e411 contains the two-direction workflow_dispatch fixture. GitHub returned HTTP 403 requiring repository admin rights for dispatch and created no run. The isolated wip/dec29-8fbc44-paused-boundary-evidence branch ran the same eval code on push. The trigger and targeted matrix selection are the only workflow differences. No production settings, clock changes, queue tuning or database writes by the observer.

- [Rust to Go, job 162511782986](https://github.com/auenkr/temporal-rs/actions/runs/52527381059/job/162511782986) passed at a00bcec31, artifact 18152090535. At 14:00 UTC on 2026-12-29, Go PID 56276 on shard 4 published tasks 3145730, 3145735 and 3145733 for runs previously associated with 1048578, 1048581 and 1048584 respectively. Next time advanced to 15:00. Fresh task ACK and removal were confirmed after 4m02s of post-refresh observation.
- [Go to Rust, job 162546240149](https://github.com/auenkr/temporal-rs/actions/runs/52537444307/job/162546240149) passed at f059c4110, artifact 18156475887. At 15:00 UTC, Rust PID 36075 on shard 2 published 3145730, 3145734 and 3145736 for the runs previously associated with 1048577, 1048580 and 1048583 respectively. Next time advanced to 16:00. Fresh task ACK and removal were confirmed after 4m03s.

Both used Rust Frontend, pinned Go Matching and Go revision 6f1263af4e13f70502187053004d4680d582e043. Each fixture chose three ordinary UUID schedules sharing one shard. The first replacement replayed each original ID after commit and before ACK. After natural removal the second crash left all three original tasks absent and unacknowledged with History stopped. The same successor implementation restarted under a new PID before the hour. Full visibility contents, xmin and ctid still matched the original snapshot five seconds before the tick.

After the tick each increased visibility version matched a new durable scheduler.scheduler core.visTask on the same shard, namespace, schedule and run, plus a success marker from the restarted PID. No old-ID success marker appeared for that PID. Memo and xmin changed, the ten future times advanced one hour, the original schedule, creation time and token 1 persisted, and actions and targets stayed zero. Both generations ended acknowledged and removed with watermark 3145737. The post-refresh physical snapshot remained stable at the final check. This reproduces the uninterrupted control's refresh under the two-crash sequence. Markers establish successful calls by task identity, not an exact attempt count.

Keep the original failures 52513774744 and 52516869268. The boundary-specific comparison applies only under LIST_PAUSED_CRASH_HOUR and leaves strict equality enabled otherwise. Build 52526710719 stopped on an unavailable assertion helper before running fixtures. Run 52527381059 failed overall because [Go to Rust job 162511782459](https://github.com/auenkr/temporal-rs/actions/runs/52527381059/job/162511782459) observed no gap between cleanup and ACK (artifact 18149224410). It stopped before the second crash. Only that direction ran again. Coverage excludes downtime spanning the tick, other Frontends and activation.
