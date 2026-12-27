# History integration checks after the readiness change

Pinned Go 6f1263af4e13f70502187053004d4680d582e043. Each entry describes
only its named revision. Keep functional comparisons separate from format
checks, server readiness and client reconnect observations.

* 32e22be08 passed CI 52060752154 and direct shard administration
  52060752743, inspection 52060752718, workflow options 52060752720,
  imports 52060752699, Nexus 52060788554 and handoff 52060793453.
  Preserve both failed strict outage traces in history-ready-checkpoint.md.
* 2911cef7a passed the shared compile step and both owners for reverse
  52062569385, forward 52062569343, close 52062569293, inspection
  52062569311 and shard administration 52062569356. These are separate
  PostgreSQL pairs. Forward and reverse use distinct cursor semantics.
* 2c7278de1 passed 52065238300 activity admin, by-ID heartbeat/completion
  and failure/cancel, and 52065238382 buffered import. Go regenerates
  physical task IDs and timestamps when the losing close is retried.
  Rust retains the earlier bytes. Keep logical comparisons separate.
  For subsequent cold and reverse reads see history-import.md.
* 7c46c8f51 passed CI 52068045948 after Actions formatting.
  On 87784c5cc the 13 paired scenarios followed by direct termination and
  session unbinding passed 52068719585 job 160998328154. Other passes
  were close outcomes 52068719570, V2 raw cursors 52068719623,
  ReapplyEvents 52068719587 and transport options 52068719583.
  CI 52068720921 caught two unformatted Go fixtures. Workflow 52070962324
  formatted history_schedule_task.go, history_signal_with_start.go and
  the total failure limit binding in History, yielding 95940bdf1.
* Default-refresh failback 52070127632 passed on 3a28ef9c8. Only the
  returning History owner was changed. The displaced version 2 owner
  remained Go. The original token was spent once after the direct owner
  probes. Do not infer results for the inverse roles.
* c0425d501 passed both V1 and V2 across persisted branch switches
  52070962637. On 069c3cb62 stale boundaries and cursor identity passed
  52074153989, and the ten activity modes passed 52074153953. The
  scheduler outage stays in SwapHistory before StartStoppedHistory.
  The overdue comparison checks durable state, not public poll order.
* 1861715e3 passed six failure modes 52072361307, cancellation persistence
  52072361421, heartbeat capability 52072361431, options transport errors
  and cancellation 52072361370, import 52072361429 and archival cross-read
  52072361383. Earlier 52070245294 stopped at rustfmt before transport.
  CI 52072363911 found history_activity_timeout_first.go needed gofmt.
* fb20ddcc0 added expiration, 52072582058. b0a30e994 passed the stricter
  runner 52072929388, Nexus delivery 52072930097 and standalone 52072936477.
  Invalid, empty and extra arguments must fail before setup. Expiration
  needs three pending and eleven terminal records per side. The paused
  case precedes the enabled stamp comparison, and timeout_first replaces
  only its own config. See history-stale-completion.md for queue evidence.
* bde03844d same-ID reactivation passed 52074502670. The next workflow
  matrix keeps that six-caller control and adds nine callers, six using
  revision 77 plus revisions 78, 79 and 80. Require the full request ID
  multiset, stable delivered event IDs and exact direct call counts at
  each restart and Go takeover. This uses a separate transport from
  the client status and cancellation tests.
* Reverse import passed 52075228586 and 52075414140. At c666c2628
  reset_token 52075414143 produced eight normalized records per owner
  with the default stamp. Four NotFound controls stayed unchanged.
  Both owners accepted the original heartbeat in phases 0, 1 and 2,
  overwriting replacement progress. The replacement could still complete
  after Go takeover. Treat the overwrite as an observed risk.
* Heartbeat delivery and failure controls passed 52073031671 including
  the evidence gate. Integrated 90a50a79 and deacedc6 without the trigger.
  Scheduler catchup passed 52075971011 with immediate checks preserved.
  Nexus backoff passed all three directions in 52076550221. Formatting
  blocked import 52076546258 before functional checks. Actions 52076687230
  formatted the sources. The six and nine caller comparisons passed
  52078679060 and raw history passed 52078678978.

## Default stack regression

CI 52075973926 on 4b4264804 and the formatting control 52078586842
on 3d442d8f0 both overflowed in activity_round_trip_with_a_real_shard.
Boxing one test call let that case pass, but 52078687137 on 1b84961dc
then overflowed in session_activities_follow_the_worker. That second
test already boxed workflow task completion.

Lease owns Context by value while the cache entry is locked. Inline
MutableState therefore enlarged each lease retained across await points.
b02477f3b boxes the state at install time, keeps it owned by the same
context and retains persisted-size accounting. The test-only workaround
was removed. Keep both tests and heartbeat_failed_write_rolls_back_before_retry
on the default stack.

On b02477f3b check job 161037868721 of 52081120632 passed. All three
tests above reported ok at 08:35:24–25 UTC with the original test
bodies. Formatting, Clippy, build, Rust tests, Go harness and protobuf
comparison passed. This records the check job only. The preceding
1b84961dc also passed the timer matrix 52078679035 and all four imports
52078679048. The earlier formatting correction 95940bdf1 passed 52072156453.

## Combined receiver checks

On 255400077 outgoing ownership passed 52083179624 and the standard
heartbeat gate passed 52083154063. Formatting blocked snapshot 52083154160,
options 52083154065 and the Go-Go import leg 52083154067. Actions
52083915358 produced c28c35147 with Rust and Go formatting.

199524fc4 adds continuous Frontends. Snapshot 52084671124, options
52084671159, four import combinations 52084671142, cross-read 52084671111,
returning Rust owner 52084705325 and heartbeat 52084671137 passed. The
heartbeat workflow independently gated 21 withdrawal cases and two Update
boundary cases per owner. Job 161049404686 confirmed the three default
stack regressions at 09:08 UTC. These results predate the closed-owner
safety change and stale heartbeat probes.

The overdue Nexus fixture uses StartStoppedHistory after stopping History
and retains the running-process guard. The scheduler's 31 second wait
remains in SwapHistory. WaitForHistoryDial observes a connection from
the existing Frontend before a single read. Keep raw cursor first-call
results separate from any Admin reconnection.

Full default stack CI 52081120632 passed b02477f3b including service
swaps and Worker controls. The combined SDK comparisons 52084671119
passed 199524fc4.

On 923802c5c job 161057041902 passed including the same three tests
at 09:26:13 UTC. Snapshot 52087096133, imports 52087096119, archival
52087096108 and stale heartbeats 52087123122 passed. Raw 52087096209
artifact 17967675610 contained 60 first calls in each trace and no
Unavailable first calls. This does not erase the prior refusal.

Nexus 52087126386 used the default ten iterations. Three all-Go rounds
reported DB 3 to 5 to 7, two requests and zero duplicates. The fourth
failed the offline retry invariant before a Rust round. The aggregate
condition alone does not identify which field changed. The separate
single-iteration control 52089713164 matches the prior strict trace
budget of two baseline and four candidate reads. It cannot establish
repeatability.

52089713164 passed all three directions once with two requests and
zero duplicates each. The repeated run's exact failure remains unknown.
The follow-up orders CHASM nodes by path, preserves byte equality and
prints each condition on failure. Count the two baseline and four
candidate Frontend calls per iteration.

199524fc4 passed all eight workflows including full CI 52084701969.
On 9c74d3379 the three stack tests passed in job 161066082617. Running
owner snapshots 52089895867, import 52089895843 and archival 52089895924
passed without the later isolated shard concurrency override.

Standalone activity creation remains a separate coverage gap. Do not
count 52088907610 as parity or accept Unimplemented as a permanent
expectation. The omitted-run workflow heartbeat needed a Rust retry.
A separate eager creation comparison cannot establish non-eager or
terminal behavior.

923802c5c passed full CI 52087119847, and 9c74d3379 passed 52089925570.
At 8d364fe7f the isolated snapshot race passed 52094350314. The ten
iteration Nexus run 52094371947 passed 30 rounds and 60 strict calls
across three directions with deterministic SQL node ordering. That
does not identify the original offline difference.

3f5351a42 passed readiness 52096434022, open snapshots 52096434004,
overdue 52096480196 and catchup 52096790445. Use history_trace=true
for catchup. The missing flag stopped 52096539804 before compilation.
Independent scheduler selectors need separate refs because the common
Evals concurrency group canceled 52096473516 and 52096477019.
50c6e1fb4 passed delayed promotion 52098017454 and in-flight guards
52098017411. Delayed timing is scoped to the delayed fixture.

The combined eager candidate uses the same Rust tree as f25e61111.
The shared activity failback harness retains delayed readiness and
post-failback reads separately from the implicit-run selector. Keep the
original session tests. Scope and exclusions are in history-standalone-create.md.

## Integrated History evidence after membership changes

* 3f5351a42 full CI 52096470552 and restart 52096532178 passed.
  99a902ead passed 52099500435, implicit failback 52099506756 and
  52099504070 with 80 successful Nexus calls across four directions.
  46fc3055a passed 52099776717 during promotion.
* f844f382e CI 52100792382 and snapshot 52100505958 passed, including
  both owners across baseline, restart and promotion. The existing
  located lease path already returned task_not_found for a closed
  workflow. Keep its release on stale task mismatch. Only the activity
  completion path needed the ahead-of-history error.
* Preserve readiness failure 52100505878 job 161100094257. After
  the native acknowledgement at 11:42:24 UTC, artifact 17974066026
  shows the old standby peers stopped by 11:42:25.711. At 11:42:25.802
  the Go Frontend fetched bootstrap addresses 7933, 7934, 7939 and
  7935. Ringpop exhausted its join at 11:43:25.634. This preceded the
  new History launch, as restoreCluster.start waits for Frontend
  readiness first. The final port 8233 refusal followed the exit.
  Do not infer a Rust acknowledgement failure. The same check passed
  at 0d2b055c8 in 52101686433. No deadline or retry changes.
* 0d2b055c8 passed scheduler deletion guards 52101734553 and strict
  lost-reply replay 52101737702. 52101741676 stopped at gofmt on
  scenarios.go. Actions 52104430006 produced 381afcac3 with only
  that formatting change.
* b7d7e88d9 ran 52105024240 with separate before/after demotion
  cells and both ownership directions. All eight passed. The
  before case brackets the one completion with two same-shard probes.
  The after case waits for evidence of demotion before spending the
  token. 52105079106 passed terminal failback. Direct ID reuse
  52105968246 passed on aff08d2d3.
* 7caa31420 received Go activity transitions 1 to 2 to 3 to 4 on
  both legs of 52108118414. Rust job 161124577547, artifact 17976430037,
  logged duplicate 4 and stale 2 against current 4 at 12:31:24.032
  and .033 UTC. Execution 01a2b77b-e823-77a5-a581-412688a643a0
  retained both database records across replay, promotion and return.
  The Go job established externally visible preservation only.
  Separate 52108123201 verified both token issuers, successful,
  failed and canceled results, exact NotFound replays and six outcomes
  on returning Go per leg.
* 64a6a9a5f adds only the public scheduler reuse fixture and notes.
  52108908130 passed with Go Frontend and only History swapped.
  Before reuse the public NotFound differed from the internal
  FailedPrecondition. After reuse the old delete closed the replacement.
  The concurrent runs both observed the latter ordering. Preserve both
  legal outcomes and their SQL assertions. 52108874902 import,
  52108874877 archival, 52108874908 demotion and 52108875037 readiness
  also passed on this revision.

Full CI passed 52104519758 on 381afcac3 and 52105083659 on b7d7e88d9.

## Reverse migration and continuation integration

Full CI 52108113572 passed on 7caa31420, including Worker controls.
At a844d2a0782ccdcd59de5c58286c2ec597e45d65 the five combined checks
passed on their first dispatch.

* Full CI 52116953487 includes job 161152688140. Both original shard
  tests and the heartbeat rollback control passed at 13:50:22 UTC.
  The PostgreSQL service swaps and Worker comparisons also passed.
* 52116902941 artifact 17980080127 contains two traces. Each recorded
  60 first calls with no Unavailable result and two sets of four V1/V2
  streams pinned across opposite branch switches. The prior Admin
  connection refusal is still documented in history-raw-token-precedence.md.
* 52116902869 kept normal, fault and rollover comparisons. Across
  the control and both History swap directions the continuation fixture
  required ten equal lines each, including inherited priorities 3 and 4.
* 52116950229 exercised same-owner reverse migration. 52116947035
  exercised both cross-owner restarts after committing the legacy
  start. Both returned FailedPrecondition with schedule closed on
  replay. Coverage is limited to idle paused schedules. The separate
  active buffered follow-up is outside this revision.

### Pending Nexus callback cancellation on combined History

Merged `aa6b6909e` into `e71ff73cc` at `36a6456dea4591911e8eeaa9c53db05bc8c5ac83` on `wip/m2-nexus-cancel`. The only conflict was the Evals scenario list. Kept all existing selectors and added `nexus_cancel_pending`. No service code changed.

Actions Evals `52127001666` passed one iteration across Go → Go, Rust → Go, Rust → Rust and Go → Rust. Each pair rejected current and explicit run cancellation before and after replacement with `FailedPrecondition` and `operation already completed`. All 16 probes preserved the execution row and retry timer. Each pair recorded versions 3 → 5 → 7, two requests including one successful retry, zero duplicates and stable Go reload. Strict Frontend tracing confirmed two baseline and six Rust-swap reads. Delayed History membership and global failover `52126984855` also passed. This covers completed operations during callback backoff only. The original isolated run is `52114748940`.

### Shared standalone retry, strict pickup and eager deadlines

`wip/m2-retry-owner` at `4bb27be277e3823cd2684ea02bbd82515b180bcd` combines `571968699` with retry takeover `eea188bab`. The timer and last-failure changes were already in `f4205c6c9`, and `1f748b264` already matched the strict root reference. Added only evals, workflows and notes from `f5505d827` and `c809d3bac`. Keep both scheduler export and standalone dispatch routing in the transfer handler.

All four Actions runs passed on this revision. Strict pickup `52130167384` checked the obsolete Matching task detail and completion on both owners. Eager timeout `52130167418` required StartToClose and Heartbeat exhaustion and exact late completion NotFound on each owner. Retry `52130167379` passed all four History pairs with Count/Stamp/StartedStamp 2/2/1 across restart, 2/2/2 after pickup, exhaustion and rejection of stale tokens. Duplicate observation was bounded. Full CI `52130184523` passed workspace checks, service swaps and isolated Worker comparisons. These restart comparisons use a shared database and do not establish cross-cluster failover.

### Interrupted import and eager timeout integration

`wip/m2-import-timeout` at `962e527541c65470598d63ffd9f33c0238916ff4` includes `9b997c5cf`, `25336cd77` and `dde761298` in order. A continuation token identifies the staged branch even before an execution row exists. Preserve batch validation before classifying duplicates and gaps. The timeout assertions already matched `b8f31ad81`, so only the manual caller and notes were reconciled before `07122a3ba`. Initial pickup evidence matches `e0b23f7ee`. No timer production changes were repeated.

Actions import `52139799790` passed all four Go/Rust pairs with duplicate replay, gap recovery and cold nodes `[1 3 4 5]` after process termination between acknowledged calls. This does not cover torn writes or lost responses. Eager timeout `52139816801` passed both owners for StartToClose and Heartbeat, including the late completion check. Full CI `52139820504` passed workspace checks, service swaps and isolated Worker comparisons.

### Direct History calls and standalone recovery

`4b3cdab51d4aa69080b29b2d1b780bbb1ab78991` on `wip/m2-recovery-pair` and `wip/m2-recovery-divergence` passed all four Actions runs below. The two refs keep namespace comparisons in separate concurrency groups. The shared verification and reconnect changes from `e9ae74a85..8c9254f30` were integrated once before combining `88b595c0e` and `fc674425f`.

- `52150152306` withheld the initial transition. Both receivers verified the missing run, recovered from a full snapshot, replayed verification after a crash before acknowledgment and converged through failback.
- `52150155606` recorded winners at version 2 count 2 and version 11 count 3 on both databases. Each pair acknowledged stale deliveries without changing records and completed from the winning state.
- `52150159209` (artifact `17993135306`) passed the combined direct reset, pause, unpause and workflow task failure comparison from `a844d2a07..6ba6d2975`. The malformed protobuf error now matches Go. These four methods were already counted indirectly. With direct child receipt, historical direct success evidence now covers at least 76 of 79 distinct methods across revisions. Keep the frozen inventory and narrower HANDOFF totals separate.
- Full CI `52150163060` passed workspace checks, service swaps and Worker comparisons. Lost snapshot response injection was outside this batch.

### Import reply loss after durable writes

Actions `52164506316` passed all four Go/Rust History pairs at `cd1561096` on `wip/m2-import-lost-response`. The fixture and notes from `dde761298..166ccd2ca` extend the interrupted import checks without changing production code. After lost staging and commit replies, retry with the older prefix token left six physical rows (`1,3,4,4,5,5`). Duplicate commit returned AlreadyExists. Each cold read returned the four original blobs once, at nodes `1,3,4,5`. This checks downstream response loss after successful writes on PostgreSQL. It does not cover partial writes or concurrent retries.

### Import handler crash with explicit rollback

Actions `52173067423` passed all four History pairs on `wip/m2-import-handler-crash` at `f254aa62c`. Each job observed an uncommitted execution insert with zero visible executions and four staged nodes. After killing History the fixture explicitly terminates the PostgreSQL backend if it still holds the test lock and verifies rollback before replacement. The unchanged token committed once, duplicate commit returned AlreadyExists and cold reads returned the original blobs at `[1 3 4 5]`. This proves recovery after rollback only. Autonomous disconnect detection and takeover with a live uncommitted transaction remain untested.
