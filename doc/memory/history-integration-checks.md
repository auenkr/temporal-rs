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
