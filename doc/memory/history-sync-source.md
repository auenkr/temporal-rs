# History SyncWorkflowState source

`wip/m6-history-sync-source` starts at the rebuild evidence commit `56374a7bf`. The tested code is `17f60861bd8fdfa31a306c4f8a13aa94b60ed0c1`. The earlier `cadb6a7cb` failed Rust compilation because the two lease bindings needed mutable access and persistence metadata is a byte string. Run 52044790619 job 160921821476 passed against pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Use `evals.yml` with `scenario=history_handoff iterations=1 frontend=go history=rust matching=go worker=go`. The harness checks the process owning `127.0.0.1:7234` on each side. Pinned Go initializes the source retriever before its global namespace condition. The receiver has separate requirements.

The probes run before repair. They compare two snapshots with independently loaded and sanitized DescribeMutableState records. Both implementations returned an empty current-transition delta and a full snapshot for an ahead failover version. The completed workflow's previous transition with history through event 3 returned a mutation plus one terminal batch. Events 4 and 5 matched the exact bytes of each run's PostgreSQL history node, 222 bytes on Go and 220 on Rust. The runs use independent IDs and timestamps. Both retained database version 4 and next event 6 for the completed workflow and version 2 and next event 3 for the open workflow, with unchanged execution info. The existing repair, migration and Go takeover checks passed afterward.

The inventory reported 59 overrides and 11 directly observed methods. Both implementations returned OK and InvalidArgument with `Namespace not set on request.` or `RunId is not valid UUID.` as appropriate. The source reads the persisted execution under the run lock and sanitizes an owned copy. It releases the lock before successor or raw history reads. Raw reads use the pinned 32-batch page size. A target without version histories receives no event blobs and can backfill separately.

At this revision standalone CHASM archetypes were explicitly guarded. The limiter follow-up below extends that coverage. The Rust handler reads persisted state directly and has no equivalent of Go's best-effort host replication progress cache or event blob cache. This comparison does not prove cache performance or receiver application, successor lookup, buffered events, disabled transition history, or nested HSM and activity deltas under concurrent traffic. The source probe is independent of M7's ReplicateWorkflowState receiver work.

## Standalone CHASM follow-up

Full source CI 52044787407 passed on 17f60861b including downstream 160927993962 and all eight isolated Worker controls. On separate branch `wip/m6-sync-chasm`, paired Actions run 52049808159 job 160937935018 passed on `dde37fffdf31a5eb0bd126d69822e7d71617bb70` using the same History-only swap. CI 52049707707 check 160937604114 passed. The downstream matrix was pending at handoff.

Pinned Go accepts the standalone flow-control concurrency limiter. Rust now uses the requested archetype for the run lease, preserving workflow lookup for zero and workflow archetypes. The fixture commits a slot under the completed workflow's business ID. It joins current_chasm_executions, executions and chasm_node_maps, checks a distinct run and verifies explicit and current-run snapshots against persisted root metadata and data. Both services rejected a malformed limiter run with InvalidArgument and `RunId is not valid UUID.`.

Only the deliberate release advanced the limiter record from 4 to 5 and its transition from 3 to 4. Two requests from transition 3 returned the persisted changed root. Transition 4 returned no changed nodes. Neither path supplied workflow history or a successor. Both services preserved the colliding workflow at database version 4 and next event 6. Slot availability, repair and Go handoff passed. This evidence covers the limiter, not arbitrary standalone types or multi-node scheduler deltas.

## Standalone Nexus operations

The limiter's full CI 52049707707 passed on dde37fffd, including downstream job 160948182844. The separate branch `wip/m6-sync-nexus` extends the existing source implementation with regression coverage. No production change was required. Actions run 52058425672 job 160965575636 passed on `f09b0780dc3dfd0374a3f36a92f1175d8be94a5d`. CI 52058366643 check 160965385980 passed on that same revision.

Use `evals.yml` with `scenario=nexus_standalone iterations=1 frontend=go history=rust matching=go worker=go`. The production matrix also runs other service combinations. The new probes run only on the disposable PostgreSQL databases temporal_baseline and temporal_rust_history with Go Frontend. Confirm six lines starting with `Nexus sync db=` in the job log. Pinned Go starts three real operations. The selected History listener at 127.0.0.1:7234 serves sync and completion, then Go rereads the exact outcomes by current and explicit run.

Completed, failed and canceled operations on each side had identical counts. Each returned matching explicit and current snapshots before and after completion. The database version advanced from 3 to 4, transition from 2 to 3 and node count from 3 to 4. The prior transition returned three changed nodes matching persisted metadata and payload bytes. The repeated mutation was protobuf-equal and the current transition returned zero changed nodes. Sync returned no workflow batches or successor. Reads left the execution, current pointer and node contents unchanged, including a separate sibling operation checked across completion. Malformed runs returned InvalidArgument with `RunId is not valid UUID.`. Existing wrong-request, duplicate completion and Go outcome assertions remain in place.

This proves source reads for Go-created Nexus operations without delivery callbacks. It does not cover Rust creation, remote application, or concurrent changes during sync. The shared PostgreSQL reader accepts explicit business and run IDs so the fixture can inspect non-workflow executions.

## Rust-created operations with delivery callbacks

The previous source comparison on f09b0780d passed full CI 52058366643. Branch `wip/m6-nexus-sync-delivery` integrates the standalone start and cancellation implementation from 40e2ba060 with 62fac7ab0 at ab77c90b0. History now accepts configured Nexus delivery callbacks at creation. It validates kind, namespace address rules, headers, callback count and aggregate size before creating the tree. External endpoints, cross-namespace starts, links and callback attachment on conflict remain guarded. This covers same-namespace worker endpoints and HTTP delivery, not other callback kinds.

Run `evals.yml` with `scenario=nexus_delivery iterations=1 frontend=go history=rust matching=go worker=go`. Only temporal_baseline and temporal_rust_history enable the new probes. Their selected History owner creates the operations, checks duplicate start, typed conflict and USE_EXISTING, and polls until the asynchronous start token is durable. The callback receiver validates headers and bodies, returns HTTP 503 once for Completed and accepts the retry. It allows one delivery each for Failed and Canceled. Go then takes over and reads back each exact result or failure and one successful callback with its attempt count by both explicit and current run.

On 90cf9c299, run 52062407763 caught an undercount in the test on pinned Go. Backoff expiry is a separate write between failed delivery and successful retry. Full CI 52062343006 passed including isolated Worker controls on that runtime. The only subsequent change in 1b5f8c77cb43dfc2f6ddf9236f85c46d8d911a86 corrected the exact expected write count in the Go comparison. Delivery 52064779730 job 160985772815 and standalone regression 52067031969 job 160992939954 both passed on this corrected commit.

Both sides persisted exactly one callback. Completed took two attempts, database version 3 to 7 and transition 2 to 6. Failed and Canceled took one attempt each, database version 3 to 5 and transition 2 to 4. Each case advanced from five nodes to six. Four nodes changed, both delta reads matched, the current delta was empty, all four snapshots matched SQL and the sibling execution stayed unchanged. Go takeover occurred after delivery, so this does not establish recovery from an owner crash during backoff.

Three automatic Frontend checks on the earlier integration push 8cd6a67eb failed before service comparisons. Runs 52060860390, 52060860386 and 52060860492 all reported the same unexpected MATCHING_TRACE_DIR source anchor in the Frontend overlay. This History branch leaves that unrelated overlay untouched.

## Callback takeover during persisted 503 backoff

Branch `wip/m6-nexus-backoff` from cb93fc8b5 adds the isolated `nexus_backoff` selector. Use `evals.yml` with `iterations=1 frontend=go history=rust matching=go worker=go`. Actions 52073980830 job 161014991848 passed on `c3fd161e6844c9cb5fcf9b2aca31ead914ad254d`. CI 52073903569 check 161014742666 passed. The new selector has its own 20-second retry configuration. The existing same-owner delivery test retains three seconds. The observed deadline includes jitter, so compare receipt time with the stored deadline.

After the receiver returned 503 the test waited for BACKING_OFF, attempt 1, a failure, completion time and future retry timestamp. The stored CHASM timer had visibility at the next millisecond. Replacement had to change PID, start the expected executable, serve both snapshots and confirm identical serialized timer and database rows before the deadline, with just one HTTP request received. The Go control replaced Go with Go. The mixed comparison replaced Rust with Go and then, on a separate operation, Go with Rust.

| History replacement | Retry after stored deadline | HTTP requests | Extra deliveries |
| --- | ---: | ---: | ---: |
| Go to Go | 8.34 ms | 2 | 0 |
| Rust to Go | 7.96 ms | 2 | 0 |
| Go to Rust | 6.50 ms | 2 | 0 |

All three recorded database versions 3, 5 and 7 and transitions 2, 4 and 6. One callback succeeded on attempt 2. The repeated sync delta contained four changed nodes, the current delta was empty and the sibling was unchanged. A fresh Go History owner rejected duplicate completion with FailedPrecondition and returned the exact outcome and attempts through both run lookups. The receiver checked for extra delivery for two seconds after success and three seconds after Go reload, and the terminal row stayed unchanged. This demonstrates controlled replacement during committed backoff. It does not establish behavior on a crash during an in-flight HTTP request or an unbounded exactly-once guarantee.

## Overdue callback recovery and Go Frontend channel timing

The earlier pre-deadline test passed full CI 52073903569. Branch `wip/m6-nexus-overdue` adds `nexus_overdue` with the same History-only matrix and separate disposable PostgreSQL databases. Actions 52084677714 job 161049325610 passed on `f08378fceeb96a47a43c2e004f1b86b1fbb9ba60`. The prior CI 52079473055 check passed on 8dbb7fc11 before timing instrumentation.

Each original owner exited before the persisted deadline. With History still stopped, the fixture waited until at least two seconds past that deadline and checked the unchanged serialized timer and execution, one received HTTP request and no History PID. Only then did it start the replacement. Times below measure the second receipt relative to the timestamp just before replacement startup, including any membership wait.

| Owners | Overdue before startup | Retry after startup request |
| --- | ---: | ---: |
| Go to Go | 2.058 s | 118.81 ms |
| Rust to Go | 2.073 s | 123.82 ms |
| Go to Rust | 2.059 s | 101.99 ms |

Each receiver saw one 503 and one successful retry. Database versions advanced 3 to 5 to 7 and transitions 2 to 4 to 6. One callback remained with two attempts. Four changed nodes matched the repeated mutation, current delta was empty and the sibling stayed unchanged. A further Go reload rejected duplicate completion and preserved the result, callback and database row. No extra deliveries appeared during the bounded observation windows.

Run 52079637184 failed after the Go to Rust retry and successful terminal SQL checks. Go History PID 31333 was ready at 08:30:41.703942 UTC. A direct duplicate request returned FailedPrecondition before public Describe failed at 08:30:41.981637. No TCP trace was available on this sample. Interim 52081898704 allowed a bounded read retry and logged no such retry. It is excluded from strict acceptance.

Strict diagnostic run 52082490948 job 161042304862 on frozen `wip/m6-nexus-overdue-wire` at 0fc3bd9f2 reproduced the same symptom. Last actual failed TCP dial was 1798361723335233875 ns Unix time. Direct duplicate rejection was recorded at 1798361732310177143. The public call began at 1798361732310212515. Its first internal invoke at 1798361732310730281 was 8.975 seconds after the refusal. The same Go Frontend channel 0x31d0d0c08008 that previously served both reads in READY made four internal attempts in TRANSIENT_FAILURE with no intervening dial. Public Unavailable arrived at 1798361732588330139. A fresh direct Describe on 7234 immediately succeeded. This distinguishes a cached refusal from a new listener refusal, consistent with scheduler sample 52076082960. The diagnostic wrapper printed Unknown on converted internal errors, so use public status and actual dial lines for classification.

The corrected fixture observes the Go Frontend's own successful TCP dial after final History shutdown, bounded at 35 seconds, without issuing a readiness RPC or resetting connection backoff. This applies only after the overdue delivery and persisted checks. Public read retries are disabled. Six reads in the passing sample had exactly six internal READY invokes and six OK results. All three reconnects had already occurred by the time of the final direct rejection in this sample. This verifies the observed ordering and single-attempt acceptance, not a production reconnect fix or a guarantee for arbitrary outage durations. No service code changed.

### Repeated overdue takeover on December 27, 2026

On 923802c5c, run 52087126386 passed three Go reloads and failed the fourth offline check. The original error combined History PID, execution text, timer bytes and request count. It cannot identify which differed. Unchanged one-iteration control 52089713164 passed. The SQL node aggregate had no ordering guarantee even though the fixture compares raw JSON. Ordering by the binary CHASM path removes that possible false difference without dropping any fields. The original cause remains unconfirmed. Failures now report each condition and separate execution metadata, state and node equality.

Actions Evals 52090005141 on dc80c5293575b4b4e39576ff2429690285819291 passed `scenario=nexus_overdue` with default ten iterations. Ten Go to Go, ten Rust to Go and ten Go to Rust rounds each reported versions 3 to 5 to 7, exactly two requests and no duplicate during observation. The strict trace gate requires two calls per baseline iteration and four per mixed iteration. All 20 and 40 respectively were READY and OK with no extra invokes. No public retry, runtime edit or additional control dispatch was needed.

### Rust to Rust overdue callback restart

Actions Evals 52094292589 on 5146d170e1b37c1c4419befe804418bd3cb4d5e4 passed `scenario=nexus_overdue` with ten default iterations. The only executable changes relative to 21536af4b add a Rust to Rust round to the candidate and require six candidate Frontend invokes per iteration. All four owner pairs passed ten times each with the same persisted timer and offline checks, database versions 3 to 5 to 7, two requests, and no duplicate observed after Go reload. Logs contain 80 READY invokes and 80 OK results, 20 baseline and 60 candidate. The pre-deadline selector is unchanged.

Original run 52087126386 artifact 17966869607 contains only the combined failure in baseline.json. In 14-history-go.log the fourth Go owner logged a retryable callback failure at 09:38:26.024 UTC on December 27, 2026 and its last shutdown messages at 09:38:26.097 followed by “All services are stopped.” The Frontend trace shows six refused dials during shutdown and downtime with no subsequent successful connection. This supports a stopped listener. The artifact lacks the harness PID map at comparison time, paired SQL row text, serialized timer samples and receiver counts. The precise failed predicate remains unknown. SQL ordering is a precaution, not a proven root cause.

### Late cancellation during a pending Nexus callback retry

The standalone cancellation fixture covers retry of an accepted cancellation. The separate `nexus_cancel_pending` selector covers a completed operation with no prior cancellation while its callback is backing off after HTTP 503. Pinned Go `Operation.RequestCancel` checks duplicate accepted request IDs before terminal status. With no accepted cancellation it returns FailedPrecondition with the exact message `operation already completed`.

Actions Evals 52114748940 on d89b7b9fe1b64f1088d7233e2a84881888ef45fb from aff08d2d3 passed `scenario=nexus_cancel_pending iterations=1`. Go to Go, Rust to Go, Rust to Rust and Go to Rust each rejected direct History cancellation for current and explicit runs before and after replacement. All 16 responses matched the pinned error, with identical SQL execution, CHASM nodes and serialized timer after each request before the deadline. Each callback had one failed request and one successful retry, versions 3 to 5 to 7, stable Go reload and no extra observed delivery. The eight final public reads passed strict Frontend trace counts. No service change was needed. This does not test cancellation of an open operation or an in-flight HTTP request.

### History system cancellation and accepted standalone replay

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 routes HistoryService.CancelNexusOperation through the system registry in go/service/history/handler.go. The sole production registration in go/chasm/lib/workflow/nexus_service.go uses NewSyncOperation for SignalWithStartWorkflowExecution. An outstanding async worker operation does not register its endpoint there. With the real token returned by PollNexusOperation, both owners returned Unknown with `handler error (NOT_FOUND): service "completion" not found` for completion/capture and `handler error (NOT_IMPLEMENTED): not implemented` for the registered synchronous operation. Repeating each call left the SQL row unchanged. No production success is reachable for this RPC in the pinned registry. The successful RPC below is distinct.

Run 52117732185 exposed the quoted service name. Runs 52119758367 and 52122165751 disproved whole-row and metadata equality on Go replay. Diagnostic 52124521642 showed Go advancing DB 6 to 7 and transition 5 to 6 while Rust stayed at 5 and 4. Both accepted the cancellation through NexusOperationService.RequestCancelNexusOperation. Rust now commits the touched root and Cancellation metadata for same-ID replay on an open operation without scheduling another cancellation. Closed-run handling is unchanged.

Actions 52126583760 at 96dc0efa46ebe22df7d49ffed8460476ddd22c5f passed nexus_standalone with history_trace=true, frontend=go history=rust matching=go worker=go iterations=1. Both peers on 7234 accepted explicit-run cancellation and duplicate, rejected the conflicting ID, and accepted current-run replay after cancellation succeeded while the operation remained STARTED. The worker and SQL checks verified one attempt. Both advanced DB 6 to 7 and transition 5 to 6. All payloads, execution state, event cursor and other node metadata stayed unchanged. Untraced handoff regression 52126633341 also passed on that SHA. No deadlines or retries changed.

### M2 integrated open cancellation replay

At `ff315f859` the two Rust files and direct fixture match `f969bd07a`.
Traced Actions `52208465851` (artifact `18016271437`) recorded DB 6 to 7
and transition 5 to 6 on both Go and Rust. Only root and Cancellation metadata
changed. Payloads stayed identical and the single-attempt check passed.
HistoryService.CancelNexusOperation returned gRPC Unknown with NOT_FOUND for
the worker endpoint and NOT_IMPLEMENTED for the synchronous target. Count
only NexusOperationService.RequestCancelNexusOperation as successful.
Untraced nexus_standalone handoff `52208512442` and full CI `52208516694`
passed on the same commit, including default PostgreSQL service swaps and
isolated Worker controls. Dedicated Matching and timing jobs were skipped.

### Acknowledged cancellation replay across History replacement

Actions Evals 52138938953 passed `scenario=nexus_cancel_swap iterations=1` at c2a2ff4f428dd36dd464776ff50ad448a52aa1ed, based on f969bd07a. Go to Go, Rust to Go, Rust to Rust and Go to Rust all reached database versions 3 → 5 → 6 → 7 and transitions 2 → 4 → 5 → 6 for started, worker acknowledgment, same-ID replay on a new PID, and canceled completion. Before replacement the cancellation child was SUCCEEDED with one attempt and the operation STARTED. Replay updated only root and cancellation metadata with unchanged payloads. A dedicated three-second Frontend queue poll observed no redispatch. Both replacement owners returned the exact canceled failure on PollNexusOperation by explicit and current run. Duplicate completion was rejected. Fresh Go History described one successful cancellation attempt and the same outcome through both lookups, with identical final SQL. This covers acknowledged replay, not a lost response or an unbounded delivery guarantee.

Runs 52131501823 and 52134204566 failed the SDK idle-poll error check. The final probe uses raw gRPC with retries disabled and requires locally triggered cancellation after the full window. Run 52137050593 exposed an independent gap after Rust to Rust completion. Rust History DescribeNexusOperation returned Unimplemented. The passing fixture uses direct Poll on both owners and Describe on a separate Go reload. It does not claim Rust Describe support. HistoryService.CancelNexusOperation rejection remains in the separate direct trace fixture.

### M2 combined cancellation replay

[Actions 52251671885](https://github.com/auenkr/temporal-rs/actions/runs/52251671885/job/161584167969)
passed at `f45e977a4` with one iteration of `nexus_cancel_swap`. All four
History pairs showed a new PID, DB 3 → 5 → 6 → 7, transitions 2 → 4 → 5 → 6
and one cancellation attempt. Each replacement returned the canceled outcome
on Poll. Fresh Go History supplied Describe. Rust Describe remains outside
this comparison. The existing system cancellation rejection path is unchanged.

### Direct standalone Nexus Describe after History replacement

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 serves `NexusOperationService.DescribeNexusOperation` on History. See `go/chasm/lib/nexusoperation/handler.go`, `operation.go`, and `go/chasm/transition_history.go`. Read the current or explicit run and return a serialized root reference. A matching token waits for an execution transition, a prior token returns immediately, and unchanged expiry returns an empty frontend response. Rust releases the lease between reads and uses the configured poll timeout and caller deadline buffer.

Initial CI 52141630785 and Evals 52141834173 exposed a generated Bytes type mismatch. CI 52142613637 and Evals 52143549735 then passed on a2818b29c, but a comparison excluding approximate size showed Rust reporting 362 bytes against 965 on Go reload. Go includes the encoded node plus path for every persisted CHASM node. The final fixture compares the entire terminal protobuf without excluding size.

Verified c96240a12ada57a62f353879cdfe8b032d9aad1d with the following Actions runs, each focused scenario using one iteration per owner pair.

- 52146728351 `nexus_cancel_swap` passed Go to Go, Rust to Go, Rust to Rust and Go to Rust. Direct checks covered open cancellation, token advancement across replacement and completion, included input, omitted input, malformed and mismatched token InvalidArgument messages, and buffered empty response for unchanged state. Persisted versions remained 3 → 5 → 6 → 7. Terminal responses matched fresh Go for all fields, including sizes 965, 962, 957 and 965 bytes respectively.
- 52146735916 `nexus_cancel_pending` passed the same four pairs. Verified callback trigger, registration, failure, exact retry deadline, then success on attempt two and requested versus omitted outcome. No duplicate observed.
- 52146817503 passed branch CI including the check job and PostgreSQL evaluation.

Scope is standalone operations supported by this History implementation. Time-dependent circuit breaker and throttle overrides, dynamically added callback links and standalone request links remain outside this projection. Future transition tokens and live concurrent wakeup during a blocked read were not compared. The implementation checks for changes at 100 ms intervals. System History cancellation remains separate.

### Integrated Nexus Describe before the seven-route merge

At ee8288075d66f90da3e8be7218ed17539ca50ed9, Actions 52276200830
(nexus_cancel_swap) and 52276207287 (nexus_cancel_pending) passed.
The swap covered one cancellation attempt, DB 3→5→6→7, transitions
2→4→5→6, changed and unchanged Describe tokens, and terminal readback.
The pending comparison saw two callback requests with no duplicate,
stable Go reload, and FailedPrecondition with identical row and timer
for both current and explicit completed requests. Describe polls at
100 ms. These runs predate the combined route checks.

### Nexus Describe future references and concurrent wakeups after takeover

Starting from 372e67259, Actions Evals 52161958224 passed at e950971429f3cdc8e6e4ec24725cad72cd08e946 with `scenario=nexus_cancel_swap iterations=1 frontend=go history=rust matching=go worker=go`. This isolates direct NexusOperationService on History. The initial owner issues the token. After PID replacement the new owner serves both waiters and the writer. No RPC has to survive a broken connection.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 `chasm/transition_history.go` returns `consts.ErrStaleState` from the predicate. The direct RPC returns `Unknown` with `cached mutable state could potentially be stale` for both a future count and a higher failover version with count reset to one. This differs from the lease reload retry path. Rust now returns that exact status and message. Eight rejections had nil responses and left the captured SQL unchanged.

For Go→Go, Rust→Go, Rust→Rust and Go→Rust, two independent non-retrying calls (current and explicit run) sent their requests and remained pending for 500 ms before each mutation. All 16 woke correctly on replay at transition 5 or completion at 6. DB versions were 3 → 5 → 6 → 7 and transitions 2 → 4 → 5 → 6. The queue stayed idle, duplicate completion returned FailedPrecondition, and terminal SQL survived rejection and Go reload unchanged.

Run 52158285397 first established Go's error and found a running response difference. Run 52159996103 isolated it to `execution_duration.nanos`. Go samples the clock in `buildExecutionInfo`, so each running sample must fall between the writer start and RPC receipt. Other fields compare exactly. Run 52160173691 then showed a Go terminal wake size of 935 versus 957 after duplicate rejection. Compare both full terminal wakes to the live response before rejection and retain the full post-rejection comparison against fresh Go. In the passing run, Go owners reported live → reloaded approximate bytes 944 → 965 and 938 → 959. Rust owners reported 962 → 962 and 965 → 965. Cache-sensitive live estimates remain a difference, with no evidence of a persistence difference. No size field is stripped or adjusted.

M2 integrated the exact three code files from e95097142. Source CI 52160213372 also completed successfully on 54941a3a7 with an identical Rust tree. These results cover the source revisions.

### Combined active Nexus Describe after Worker lease integration

Revision cec677b08500aa413be60500bb4d378f9f15f411 builds on f3a502698.
The active CHASM Describe handler, projection, long poll, shared cancellation
helper and swap fixture from the ac395bf4c comparison (52225752588) were
already present. The c06c5bcaf close behavior and existing termination and
deletion checks were retained. Only the missing Describe workflow caller
and trace assertions were added. The follow-up leaves manual dispatch enabled.

Actions 52403140668, job 162096408071, artifact 18094688239 passed
nexus_cancel_swap with Go 6f1263af4e13f70502187053004d4680d582e043 peers.
Go to Go, Rust to Go, Rust to Rust and Go to Rust each changed History PID,
recorded DB versions 3 → 5 → 6 → 7 and transitions 2 → 4 → 5 → 6, and
finished canceled after one attempt. Both current and explicit reads woke
on replay and close. Malformed and mismatched tokens returned InvalidArgument.
Future transition and epoch references returned Unknown with no response.
An unchanged token timed out with an empty response. Terminal readback
matched cold Go.

This verifies active NexusOperationService.DescribeNexusOperation directly.
It does not exercise passive replication or public Frontend routing through
DescribeNexusOperationExecution. The Rust Frontend requires an explicit run ID
when a long-poll token is present, while direct CHASM also tests current-run
reads. Count this separately from the strict 79 HistoryService methods.
