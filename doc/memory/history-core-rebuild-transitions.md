# Classic History rebuild inventory

Reviewed against Go 6f1263af4. The initial inventory at Rust 83404b1c6
identified bounded time skipping as missing from administrative rebuild.

## Bounded local clock replay

Select `rebuild=true` in History time skipping. Each writer uses a separate
PostgreSQL database and the clock-enabled local namespace. Stop History,
replace it with the other implementation, rebuild twice, then swap back
and repeat. The harness checks distinct PIDs and executables. Go Frontend
and Matching stay fixed. The original history must remain identical, with
one database version increment per repair and unchanged branch and next ID.

* Only the fresh state allocated by administrative repair opts into local
  bounded replay. Replay shares clock mutation with the active writer
  without appending another transition. The final passive snapshot here
  is a local database overwrite. The normal passive guard stays in place.
* Go `service/history/workflow/mutable_state_rebuilder.go` calls
  `ApplyWorkflowExecutionTimeSkippingTransitionedEvent` in `timeskipping.go`.
  Reject absent time-skipping state or a missing target without the
  disable flag. Derive skipped duration from recorded event time and
  target. Go regenerates timer tasks on active transactions only.
* Keep passive transaction and state sync guards in `transaction.rs` and
  `state_sync.rs` until the corresponding comparisons establish that the
  standby never dispatches a timer. Unbounded and inherited clocks require
  separate evidence.

[Run 53160074479](https://github.com/auenkr/temporal-rs/actions/runs/53160074479)
passed at `8856423b20b3e8530e0ce4002b22b716d9c39422`. Both directions
matched for the reached 30-minute target, the 10-minute timer that fired
and closed first, and the 40-minute pending timer. The pending timer
produced one new UserTimer per full repair. The fired timer produced
only DeleteHistoryEvent. Go creates two WorkflowRunTimeout tasks on the
open runs through task refresh and expiration refresh. Compare the new
task multiset for each overwrite, not all historical queue rows.

Go recomputes an unpropagated fast-forward target from current time at
rebuild. Preserve recorded skipped duration independently of that target.
Use physical shard time for the administrative rebuild timestamp.

[Run 53161139246](https://github.com/auenkr/temporal-rs/actions/runs/53161139246)
at `019af1cbd4db1bab737c68d03ade06701fcb74d7` passed four Rust tests but
exposed an incorrect nanosecond assertion on the pending wake-up. Go
`service/history/shard/task_key_generator.go` adds one millisecond then
truncates to milliseconds for the persisted visibility time.

[Run 53162350386](https://github.com/auenkr/temporal-rs/actions/runs/53162350386)
passed at `90954f75f4b7daf86084625bd3d0803f1975bc33`. Four focused Rust
tests passed, including rejection without clock state or target, and a
disable-only event that neither appends history nor advances the clock.
Go → Rust → Go and Rust → Go → Rust each performed 16 repairs across four
workflows. Each pending fast-forward on the unpolled queue produced one
TimeskippingTimer carrying the exact clock transition stamp and rounded
deadline, with count zero and next event ID 3. No new user timer appeared
for the already fired timer. The fixture checks pending tasks at persistence
time and does not wait 30 minutes for the fast-forward wake-up.

## Inherited starts and configuration sessions

Go `workflow/timeskipping.go` initializes inherited clocks with the prior
offset, session count and absolute target. The workflow start event already
has a virtual timestamp. Do not add the offset to that event again.
The local administrative path uses the existing bounded start validation
and rejects missing predecessor IDs, missing first-run IDs and self-links.
The history is the source of ancestry, with no lookup of a retained parent.

Go `MutableStateImpl.ApplyWorkflowExecutionOptionsUpdatedEvent` uses the
explicit update bit. A nil config without the bit means no change. With
the bit it removes a previous config and clears the fast-forward target.
Replacing a target starts a new session at the current virtual time,
including the elapsed skips from previous sessions. Reset the count, keep
the initial and accumulated durations, and let subsequent recorded events
advance the clock. Do not regenerate timers for superseded targets.

[Run 53163751222](https://github.com/auenkr/temporal-rs/actions/runs/53163751222)
at `b2e136f6f45bff941cb253c3ff71bf12f3857e10` confirmed that Go rejects
a specific run ID on PollWorkflowExecutionTimeSkipping. Poll by workflow ID
and keep explicit run IDs for history, SQL and repair.

[Run 53165552308](https://github.com/auenkr/temporal-rs/actions/runs/53165552308)
at `3d8da68c0` passed inherited replay on Rust but rejected a Go options
transition. Go shares the config pointer between the event and state until
commit, so a completed session can already be marked disabled in its options
event. [Run 53166708615](https://github.com/auenkr/temporal-rs/actions/runs/53166708615)
at `654d951f8` confirmed those event contents and passed replacement, then
exposed a load guard rejecting cleared clocks. A local cleared session has
no config or target, count zero, a retained duration and a stamp to invalidate
the old wake-up. Keep the normal offset, namespace and ancestry checks.

[Run 53167770195](https://github.com/auenkr/temporal-rs/actions/runs/53167770195)
passed at `e000623ef36cdb0a1784230b0ab9735a73fef047` against Go
`6f1263af4e13f70502187053004d4680d582e043`. Four Rust tests and 72
repairs passed. Eight cases per writer, twice on each successive owner,
covered both Go → Rust → Go and Rust → Go → Rust. Continue-As-New ended
with three skips and retry with four, including the three-minute backoff.
Successors retained their original absolute target and initial offset.
Each predecessor produced only a deletion timer. Event sequences remained
identical across both repairs and owner changes.

The additional eight repairs used Go-written option histories on both
owners. After workflow task completion 4, options 5 and skip 6 precede
options 7. Replacement adds skip 8, count one. Clear ends at 7, count zero.
Neither recreates a fast-forward wake-up. Rust live options writes remain
guarded. Parent-child inheritance, unbounded clocks and remote recovery
remain outside this implementation. A propagated target already overdue
at rebuild with subsequent recorded skips was not exercised.

## Local parent and child clock replay

At Go `6f1263af4e13f70502187053004d4680d582e043`, compare
`PropagateTimeSkippingToOtherExecution` with `propagateTimeSkippingToNextRun`.
A child starts its own run chain with count zero. An inherited positive
offset survives DisablePropagation, even with no config, target or forward
stamp. A child started before its parent's first skip can instead receive
an absolute target with no initial duration. Keep the local namespace,
parent run, initiation ID and first-run checks separate from successor
ancestry. Administrative reconstruction drops the parent's shard clock.

Go `applyFastForward` tests an inherited deadline against shard time plus
the initial offset. A deadline already due at rebuild disables the session
immediately. Recorded transitions still advance count and offset, including
skips that predate the deadline. Use event time for those deltas. Full
refresh schedules the pending user timer at logical expiry minus the final
offset, with the shard's persistence tick. It must not revive a reached
fast-forward. Compare new rows per overwrite because previous queue rows
can still be present.

Use History time skipping with `rebuild=true`. The Go writer creates
clockQueued on a queue with no poller, clockOffset with propagation
disabled after a one-minute skip, and clockOverdue with a short remaining
window. Wait for the inherited deadline before swapping Go → Rust → Go.
Each owner repairs each child twice. The Rust writer continues to cover
the reverse sequence for successor chains. Live Rust creation of timed
children, parents with pending children, unbounded sessions, cross-namespace
clocks and remote recovery remain outside this local repair comparison.

[Run 53256271677](https://github.com/auenkr/temporal-rs/actions/runs/53256271677)
at `3309bcf0259a4871779493bf9495471373d3ff82` passed five Rust tests,
then the Go fixture timed out waiting for a transition after the timer.
Go can skip before the first child workflow task is scheduled. In this
history the start already has a disabled config, event 2 completes the
fast-forward, event 3 schedules the task and event 6 starts the timer.
Leaving the child queue unpolled does not block that initial skip.

[Run 53257879337](https://github.com/auenkr/temporal-rs/actions/runs/53257879337/job/164929848870)
passed at `9532704e4e607b1089a51ed782f11004974bc1cc`. Five Rust tests
and 84 repairs passed, including 12 child repairs. Both owners reported
next event IDs 7, 6 and 4 for overdue, offset-only and queued children,
respectively. Each overdue and offset-only repair regenerated one user
timer at the expected physical deadline. No child regenerated a forward
timer. The queued and overdue children retained one skip and the offset-only
child retained zero. Both service replacement sequences verified executable
and PID changes.

## Live local child clocks

The follow-up from `52594c3d9` uses both writers for the three child
cases above. In pinned Go, `AddStartChildWorkflowExecutionInitiatedEvent`
captures the clock before the parent becomes blocked on a pending child.
`transfer_queue_active_task_executor.go` takes the propagation from that
event. Rust `history_request` already adds the propagated offset to its
input time for expiration and backoff, so pass physical shard time there.
Compute the child's logical start separately from the same initial offset.
Never take a fresh copy of the parent's clock at transfer retry time.

`findNextSkipTarget` excludes run expiration until the first task. For a
child without backoff the inherited target remains eligible during the
initial commit. Go shares the start config until commit, so disabling
the session also changes the persisted start event. Keep the initiation
config unchanged. Compare its fast-forward config, propagation, parent
link and child run ID with child history. Count child starts and execution
rows across replacements, then check freshly generated timer rows and
unchanged events across each pair of repairs. These checks do not inject
a lost transfer reply or test forced duplicate delivery.

Time-skipping child starts are limited to same-namespace local workflows
with a parent clock, bounded propagated fast-forward or positive offset.
Child retry policies, cron, delayed starts, unbounded enabled clocks and
remote clock writes remain guarded. Options writes still use Go only.

## Other boundaries

* ActivityPropertiesModifiedExternally and WorkflowPropertiesModifiedExternally
  return Unimplemented in both rebuilders. Unknown events still require a
  recognized pending-item transition. Classic Nexus events, including failed
  cancellation, have a replay handler in Rust.
* `engine/reset/repair.rs` guards buffered events and component children.
  A history-only rebuild cannot infer unflushed state. Preserve this guard.
* `engine/replication.rs` guards partial batch overlap, missing predecessors,
  competing continuations and non-current forks, bundled reset successors,
  former-owner conflicts and failover redrive. Fork recovery rejects buffered
  or transition-tracked branches and non-discardable tails. These are separate
  ownership and reapplication problems. Do not broaden the replay event
  match to accept them.

[Run 53263906326](https://github.com/auenkr/temporal-rs/actions/runs/53263906326/job/164948895085)
passed at `1fe523270ebba16ed49e2ee90133530611042383` against Go
`6f1263af4e13f70502187053004d4680d582e043`. Six Rust tests and 96 repairs
passed. All 24 child repairs matched in Go → Rust → Go and Rust → Go → Rust.
Overdue, offset-only and queued next IDs were 7, 6 and 4 with counts 1, 0
and 1. Only the first two had a user timer and all had two run timeouts.
[Earlier run](https://github.com/auenkr/temporal-rs/actions/runs/53261645495)
stopped at formatting, before the build.

## Local child retries with inherited clocks

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` sets up a retry in
`service/history/workflow/retry.go` using the original parent and initiation
identity. `propagateTimeSkippingToNextRun` copies the child's effective config,
accumulated duration, session count and absolute target. Only the initial child
transfer starts with count zero. A reached target remains visible to pollers.
Retry eligibility compares virtual now plus backoff against execution expiry.

The live child can spend its entire remaining fast-forward budget before its
first workflow task. The synthetic Rust clock test also covers an enabled
retry with 10 seconds inherited, execution at second 50 and target at second
30. Two advances produce one transition and leave 20 seconds of physical
backoff. A rebuild before physical expiry sees the disabled start config
and a nonzero inherited count. Accept the recorded event 2 at the inherited
target once. The first [test run](https://github.com/auenkr/temporal-rs/actions/runs/53279083436)
checked the event ID too early, before flushing buffered history.

The [first differential run](https://github.com/auenkr/temporal-rs/actions/runs/53280533671)
found two pending retry timers during Rust repair of a Go history. Full task
refresh and timeout restart both regenerate workflow start tasks. Check the
type, run and physical deadline of each new row on every pass. The task
handler ignores a later backoff delivery once the first workflow task has
been scheduled. The eval checks unchanged histories and branch, one parent
initiation and child start, two execution rows across a retry, and one row
when expiry prevents a retry. It does not wait 20 minutes for the repaired
pending timers to fire. A separate three-second retry reaches a user timer
before replacement and must regenerate no backoff timers.

[Run 53282373106](https://github.com/auenkr/temporal-rs/actions/runs/53282373106/job/165007800858)
passed at `9a4114721e644497b6a1caae2f2963c9bcfb0d14` from base
`f0fb49a462f92e0a9b820aa16e0f8422347e14a1`. Seven Rust tests and 136 repairs
passed, including 40 child retry repairs across Go → Rust → Go and Rust → Go
→ Rust. Every retry case retained count 1 and a reached target. The pending
successor had next ID 2 and two backoff rows. The elapsed successor had next
ID 6 and one user timer. The expired child closed at next ID 7 with retry
state Timeout and no successor. Scope remains same-namespace local children
with finite attempts. Cron, remote and unbounded timed retries remain guarded.

## Real-time delivery after child retry repair

[Run 53284695849](https://github.com/auenkr/temporal-rs/actions/runs/53284695849/job/165015260350)
passed at `1f43db5a1fe7c6a01525416869e9be0ad27bba42` on base
`d9193c88f45135c6392d610425cc91572d70ec2e` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. The existing seven Rust tests
and 136 repairs passed alongside eight new repairs of pending successors.
The two disposable databases exercised Go → Rust → Go and Rust → Go → Rust.
Each replacement repaired both pending retries twice before delivery. The
returning process read byte-equivalent protobuf values for the closed parent
and successor histories. No additional SDK poller was needed.

`evals/internal/scenarios/history_time_delivery.go` uses a 12-second inherited
fast-forward window and 32-second retry delay. Subtract the inherited offset
from the virtual start plus backoff to obtain physical due time. Check the
recorded schedule timestamp against that deadline even when observing late.
The successful child had exactly five successor events (start, one workflow
task scheduled, started and completed, then workflow completion). Its parent
received one completion and returned attempt 2. The other parent timed out
after 18 seconds and its terminate policy closed the successor during backoff.
Only start and termination appeared, even after the original retry deadline.
Both chains had exactly two execution rows. No Rust discrepancy was observed.

This tests parent expiry during a live backoff. The separate `clockRetryExpires`
fixture covers the child's own execution budget, since Go declines a retry
that would start after that deadline. The checks cover persisted workflow
delivery and parent outcome, without counting internal timer dequeue attempts.

## Bounded local child cron after History replacement

[Run 53287012421](https://github.com/auenkr/temporal-rs/actions/runs/53287012421/job/165022660950)
passed at `3f72d67e999f67169323c3f9329d115b63fdb99d` from base
`421122b951b8b32b3091b7623220195d8200e73d` against Go
`6f1263af4e13f70502187053004d4680d582e043`. Seven Rust tests and 164 repairs
passed. Twenty repairs cover cron. Each replacement rebuilt three initial
runs twice and each returning owner rebuilt two pending successors twice.
Go → Rust → Go and Rust → Go → Rust yielded the same five observations each.

* Go `common/util.go` sets the initial cron initiator and computes the first
  delay in virtual time. `common/backoff/cron.go` computes the next tick from
  the previous execution time and rounds the delay up to whole seconds.
  `workflow/task_generator.go` chooses cron before retry for timers regenerated
  by a skip. Ordinary refresh uses the start event initiator instead.
* The workflow task completion handler tries retry first on failure. A cron
  successor resets attempt to one and keeps the parent's initiation identity,
  first run ID, offset, count and target. A replayed predecessor lacks the
  shard-local parent clock. Require it on initial live transfer and validate
  successor ancestry separately.
* `history_time_cron.go` uses `@every 40s` with a 16-second inherited target.
  On success the next tick carried a completion result. On failure a three-
  second retry ran before cron resumed with the prior failure. Neither first
  nor second ticks fired early. Explicit termination after the second tick
  produced one parent termination notification and parent failure in both
  chains, with two and three child rows respectively. A third parent's
  18-second timeout terminated its child before any workflow task.

Scope is local same-namespace child workflow cron with an inherited bounded
fast-forward target. Offset-only cron, remote clocks, unbounded retries and
timed root cron remain guarded. This exercise covers a target expiring before
the first tick, not calendar or DST boundaries, multi-tick active skipping,
or expiry of the child's own overall execution timeout. The classic scheduler
is separate and unchanged.

## Child cron across UTC calendar boundaries and execution expiry

[Run 53289169720](https://github.com/auenkr/temporal-rs/actions/runs/53289169720/job/165029421164)
passed at `6af334bb41dcde4e3e0e1cab8021e1400ddd371a` from base
`8273f783f3b0669c42bbb6a8d619e322d6a5194a`, with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Seven Rust tests, the existing
164 repairs and both new calendar histories per writer passed. Each database
used one History owner at a time, Go → Rust → Go or Rust → Go → Rust.

Go `workflow/task_generator.go` regenerates an already-created chain execution
timeout after an offset change. Rust previously regenerated only the run
timeout. Reuse the chain task constructor with the first run ID and empty run
ID. A run timeout can hide the missing chain timer. Before replacement the
fixture decodes SQL timer rows and checks exactly one chain timer at the
logical expiration minus accumulated skip, with the persistence millisecond
tick. Stale rows from older offsets have other deadlines.

`history_time_calendar.go` starts a minute cron near 23:58:30 UTC. Two full
backoff skips deliver the 23:59 and midnight ticks. A partial third skip stops
at the inherited target about eight seconds after midnight. The year boundary
chain expires during the third backoff (125-second lifetime, three runs). The
leap-day chain crosses February 29 into March 1, delivers tick three after
the return swap and expires during backoff four (185 seconds, four runs).
Each completed run has one on-time workflow task and an incrementing result.
Each final run has zero workflow tasks and no successor. Each parent records
one child start and one child timeout and fails. The year case is read again
after the missed tick to check that the terminal history remains stable.

These cases preserve the original chain deadline through service swaps.
Administrative rebuild restarts timeouts, so the calendar cases intentionally
avoid it. UTC minute schedules do not cover named-zone DST transitions.

## Named-zone child cron through the New York gap and fold

[Run 53302560757](https://github.com/auenkr/temporal-rs/actions/runs/53302560757/job/165071466611)
passed at `d9e15635987f868f7b2950a417529d33ccbad44c` from base
`d86dbdcd160d2fbcc315dc0ef0341151b49dd69d` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Both Go → Rust → Go and
Rust → Go → Rust matched. Seven Rust tests and the existing 164 repairs
also passed. [Run 53291939799](https://github.com/auenkr/temporal-rs/actions/runs/53291939799)
hit the 40-minute limit compiling dependencies. Rebuild comparisons now
allow 120 minutes for the job. The scenario time bounds are unchanged.

`history_time_calendar.go` derives the next year's transitions from Go
`ZoneBounds` and verifies both local offsets before constructing expected
UTC instants independently of the cron parsers. Both cases transfer a
pending backoff across replacements without restarting the execution budget.

* `CRON_TZ=America/New_York` dispatched 01:59 EST, 03:00 EDT and 03:01 EDT.
  The missing hour produced no dispatch. Three skips and four runs were
  recorded, with the final run timing out before 03:02 EDT.
* `TZ=America/New_York` dispatched 01:01 EDT, 01:02 EDT, 01:00 EST and
  01:01 EST. The two 01:01 slots are distinct instants one hour apart.
  Four skips and five runs were recorded. The last run timed out before
  01:02 EST.

The fixture checks one on-time task per completed run, successive results,
one adjusted chain timer, one terminal child timeout without a successor,
and one parent notification followed by parent failure. No production
difference surfaced. Coverage is limited to the tested New York one-hour
transitions, local bounded clocks and persisted events. Other zone rules,
non-hour changes and internal dequeue counts remain unverified.
