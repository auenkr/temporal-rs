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
