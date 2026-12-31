# Selected manual starts across History handover

Go calls Invoker.addTasks on migration without running workflows. A pair
already selected as attempts 1 and -1 has no fresh start to process. Schedule
Execute directly; reselecting would change the persisted processing mark.

The eval-scheduler-chain fixture accepts one manual SKIP or BUFFER_ONE leader
followed by a deferred BUFFER_ONE, with distinct request and workflow IDs,
no backoff, no runs and no callbacks. The SKIP default does not override the
deferred trigger's explicit policy. This is not support for automatic starts
or for retrying a tracked RPC after a persisted backoff.

Run evals.yml with scheduler_mixed, only History set to Rust, one iteration.
The two selected cases compare the untouched pair and watermark while the
first reply is held, then check recovery, callback ordering and both run IDs.
The two fresh cases remain controls. Go-to-Go is the baseline for Go-to-Rust,
Rust-to-Go and Rust-to-Rust.

Go also re-enables a deferred start when no pending or running start remains.
The unblocked case imports a deferred BUFFER_ONE followed by fresh SKIP,
BUFFER_ONE and BUFFER_ONE. The former waiter must lead, the first new
BUFFER_ONE must wait and the other two must count as skipped. Only a single
leading deferred BUFFER_ONE followed by fresh starts is accepted on this path.

## Verification

[Actions 52735075286](https://github.com/auenkr/temporal-rs/actions/runs/52735075286)
passed on `87bb1b0ed` with PostgreSQL and one iteration. Both columns passed
for `scheduler_mixed_skip`, `scheduler_mixed_buffer`, `scheduler_selected_skip`,
`scheduler_selected_buffer` and `scheduler_unblocked_buffer`. The unblocked
case reported two skips and deferred index 2 across all three candidate
owner pairs. Candidate timings cover three pairs versus one for the baseline;
they are not per-handover latency comparisons.

## Fresh arrivals behind a selected pair

At Go pin `6f1263af4`, Invoker.addTasks independently arms ProcessBuffer
for new starts and Execute for an eligible pending start. ProcessBuffer
considers an existing deferred BUFFER_ONE before later arrivals. In the
instrumented manual import path, allow only attempt-zero entries after the
validated pair. Schedule both tasks; do not reset the leader or its waiter.
Production migration guards and tracked dispatch remain unchanged.

The focused `scheduler_buffer_one` comparison includes a fresh control and
`scheduler_selected_arrivals`. The latter imports attempts 1, -1, 0, 0
(SKIP, BUFFER_ONE, SKIP, BUFFER_ONE). Before releasing the first reply, both
original entries must match their imported protobuf values, the processing
mark must advance and both arrivals must count as skipped. The existing
handover checks then require two ordered completions and payload continuity.

[Actions 52752289625](https://github.com/auenkr/temporal-rs/actions/runs/52752289625)
passed on `2af5ef232` with PostgreSQL and one iteration. Both the fresh
control and selected-arrivals case passed against the Go baseline. Go-to-Rust,
Rust-to-Go and Rust-to-Rust each retained the original waiter at index 1,
reported two skips and completed two ordered executions with matching payloads.

## Pending leader with an open waiting slot

At pin `6f1263af4`, Go's `hasPendingOrRunningStart` counts a tracked
attempt before its run ID is known. ProcessBuffer excludes the leader
from selection but uses it as the overlap blocker. The instrumented manual
import now also admits one attempt-1 leader followed only by fresh starts.
It still rejects two leaders, backoff, or a deferred SKIP. No production
admission or dispatch checks changed.

`scheduler_pending_open_slot` in `scheduler_buffer_one` imports BUFFER_ONE,
SKIP, BUFFER_ONE, BUFFER_ONE at attempts 1, 0, 0, 0. The held reply lets
the comparison inspect the original leader and the trigger at index 2,
whose only change should be attempt -1. The first SKIP and last BUFFER_ONE
must be discarded, the mark must advance, and only the two retained IDs
may complete across the History swap.

[Actions 52763456656](https://github.com/auenkr/temporal-rs/actions/runs/52763456656)
passed on `60b29304c` (PostgreSQL, one iteration). The open-slot case and
both controls passed against pinned Go. Go-to-Rust, Rust-to-Go and Rust-to-Rust
each reported deferred index 2, two skips, and two ordered executions with
matching payloads.

## Live competition after importing only the leader

The full-slot import case above already covers a stored waiter plus competing
arrivals. At Go pin `6f1263af4`, Invoker.addTasks also schedules Execute for a
lone attempt-1 start without advancing the processing mark. The instrumented
manual import admits this singleton under the existing no-run, no-backoff
and no-callback restrictions. Production migration remains unchanged.

The `scheduler_patch` selector now pairs the fresh control with
`scheduler_pending_patch`. Wait for the imported SKIP leader's reply to be
held and check its unchanged mark and request before issuing any patches.
Send SKIP, BUFFER_ONE, SKIP and BUFFER_ONE twice each with stable request IDs.
Only the first BUFFER_ONE may wait. The original run must survive the patches
and History replacement; replay after replacement must not add more starts.

[Actions 52776280209](https://github.com/auenkr/temporal-rs/actions/runs/52776280209)
passed on `18c0d315b` (PostgreSQL, one iteration). Both patch cases passed
against pinned Go. Go-to-Rust, Rust-to-Go and Rust-to-Rust retained index 2
and reported five skips: three before replacement and two new triggers
afterward. Each completed exactly two ordered runs with matching payloads.

## Update while the first start is awaiting acknowledgment

At Go pin `6f1263af4`, Scheduler.Update checks the token and replaces the
schedule without clearing the invoker. The instrumented Rust exception is
limited to changing notes on a paused manual schedule with an attempt-1
leader and an attempt-minus-one BUFFER_ONE waiter. It excludes changes to
the action, policy, spec, pause flag, memo and search attributes. Production
still rejects updates with buffered starts.

The `scheduler_patch` selector includes `scheduler_pending_update`. Update
the stored schedule while the SKIP leader's reply is held, then try a fresh
request ID with the old token and require FailedPrecondition. Replay the
original ID before and after replacing History. Check the same schedule run,
one token increment, unchanged update time on replay, retained start IDs and
ordered completion of both workflows with the original payloads.

[Actions 52786975608](https://github.com/auenkr/temporal-rs/actions/runs/52786975608)
passed on `84f9e51b5` (PostgreSQL, one iteration). All three scenarios
passed against pinned Go. The update case reported no skips, the original
waiter at index 1 and two ordered completions with matching payloads for
Go-to-Rust, Rust-to-Go and Rust-to-Rust.

## Pause and resume with a selected manual pair

At Go pin `6f1263af4`, Scheduler.Update checks the conflict token and
restarts the generator without resetting the invoker. ProcessBuffer applies
useScheduledAction only to automatic starts. Manual starts can finish even
when the schedule is paused or its remaining automatic actions are zero.

`scheduler_pending_resume` in `scheduler_patch` imports a paused manual
SKIP leader and BUFFER_ONE waiter with limited actions exhausted. While the
first reply is held, use UpdateSchedule to resume, pause and resume again.
Each transition checks replay, stale-token rejection and the exact pending
pair and processing mark. Replace History while resumed, then check both
completions and replay the last update across restarts.

Only the instrumented chain permits this transition. The action budget,
spec, policies and target cannot change. A resumed schedule must have zero
remaining limited actions. This does not add active automatic overlap,
PatchSchedule pause commands, or general unpaused migration support.

[Actions 52804013345](https://github.com/auenkr/temporal-rs/actions/runs/52804013345)
passed on `0b49b8369` (PostgreSQL, one iteration). All four comparisons
passed against pinned Go. The resumed case kept waiter index 1 with zero
skips and exactly two ordered runs with matching payloads for Go-to-Rust,
Rust-to-Go and Rust-to-Rust. This supersedes build failure 52800368018:
read scheduler data after the mutable component lookup to avoid E0502.

## Resume before the next automatic action

At Go pin `6f1263af4`, ProcessTimeRange keeps the action cursor at the
last update on an empty active interval (EnableGeneratorJitterFix defaults
to true). The task watermark advances independently. Manual starts neither
consume the automatic budget nor suppress the next generator wake.

The instrumented manual pair now permits a positive limited budget during
UpdateSchedule pause/resume. It still rejects budget changes, unlimited
resume and non-manual batches. If an automatic action is already due,
the generator fails before advancing past it; dispatching that action is
not covered here. Production admission is unchanged.

The dedicated `scheduler_pending_budget` selector repeats the held-reply
resume/pause/resume and stale-token checks with two automatic actions left.
The hourly fixture uses a half-hour phase near the top of the hour to keep
the comparison before the next tick. Inspect the persisted action cursor,
task watermark, two future times and next wake while resumed and after
both manual completions. Final Go Describe must also show two future times.

[Actions 52819519422](https://github.com/auenkr/temporal-rs/actions/runs/52819519422)
on `a44eaedcf` passed the budget case including all three handover directions.
The grouped run failed in the separate `scheduler_pending_patch` Rust-to-Rust
control waiting 90 seconds for stale write rejection. Keep the original patch
group intact and run the budget case alone with the same transport overlay,
instrumented Rust build and History-only comparison.

[Focused Actions 52833429099](https://github.com/auenkr/temporal-rs/actions/runs/52833429099)
passed on `acb31d44e` (PostgreSQL, one iteration). Go-to-Go, Go-to-Rust,
Rust-to-Go and Rust-to-Rust each retained both future actions, skipped zero
starts and completed the two manual runs in order with matching payloads.
This run did not retry or resolve the separate stale-write timeout.

## Pending patch stale rejection was split across log lines

In [job 163501399706](https://github.com/auenkr/temporal-rs/actions/runs/52819519422/job/163501399706),
inspect [artifact 18274416068](https://github.com/auenkr/temporal-rs/actions/runs/52819519422/artifacts/18274416068),
`rust_history_matching-logs/30-history-rust.log` lines 102–103. The old
Rust owner emitted the rejection prefix and the exact request ID
`sched-buffer-0eff6e74-77c6-4ed2-a12b-fd29a3a88376`. A JSON shard-stop
record interrupted the marker immediately after the ID. The reason on
the next line says previous range 27, new range 28. The transfer warning
for task 28311553 confirms ShardOwnershipLostError. Log 31 holds the
same request and target run at range 28. The replacement check passed at
20:08:49.675 UTC and the rejection appeared at 20:08:49.681 UTC. The
probe failed at 20:08:57.682 UTC. Its resumed context lasts eight seconds,
although waitFor prints its generic 90-second startup timeout.

History stdout and stderr share a file. Formatted stderr arguments can
be written separately. The probe requires a single line with the exact
request and both range labels before it repeats the database checks.
Do not accept an unrelated ownership warning or join arbitrary lines.
Commit `773f0b7ea` formats each eval-scheduler-chain dispatch marker with
its newline before write_all. The test writer injects a shard log after
every write and contrasts the recorded split with the intact marker.
This addresses interleaved formatting writes, without assuming arbitrary
short writes are atomic. Production dispatch and the probe are unchanged.

[Focused proof 52844531128](https://github.com/auenkr/temporal-rs/actions/runs/52844531128/job/163586331841)
checked out `773f0b7eade76cebff6b518c4211cd062c86d339` and passed the
feature-enabled regression and workspace formatting. The initial proof
passed the regression but required formatting changes. No hourly eval
was dispatched. The failed run never reached the post-rejection SQL
check for that arm, so a fresh live pending-patch run is still needed
to establish end-to-end success on the fix.

## Live pending-patch rejection verified after marker fix

[Focused Actions 52848556033](https://github.com/auenkr/temporal-rs/actions/runs/52848556033/job/163600161207)
passed on `eaada21f81ea5635fa91f5e5d7843b99a422dc52` above `35e859f00`.
The prior hourly run 52844401849 finished before dispatch. No duplicate
was present. Select `scheduler_pending_patch`, one iteration, PostgreSQL,
History Rust and other services Go. The focused selector uses the original
case, transport overlay and eval-scheduler-chain build. It keeps the grouped
scheduler_patch cases intact and checks the exact scenario in both reports.
[Artifact 18283986327](https://github.com/auenkr/temporal-rs/actions/runs/52848556033/artifacts/18283986327)
belongs to the tested revision.

The stale owner's rejection matched its request and the observed range
change in all four directions. Go to Go and Go to Rust each moved 2 to 3,
Rust to Go moved 7 to 8, and Rust to Rust moved 12 to 13. For the last
arm, request `sched-buffer-4e47d8e1-ebe3-4ce5-b5d5-3e5836cacced` produced
a complete rejection line. Before and after resuming the old owner, the
replacement retained run `da4ddf42-5655-404a-acc1-bae4c41db453`, one target
execution, the pending leader and the unchanged deferred action. All arms
reached phase 2 with five skips, deferred index 2 and exactly two ordered
executions with matching payloads. This satisfies the outstanding live
check for the marker fix. It does not rerun the entire grouped matrix.

## One automatic hourly boundary

`scheduler_pending_due` starts the migration cursor one second before the
current UTC hour. Pinned Go `6f1263af4` generates the request from the
pre-selection token and both fire timestamps. `useScheduledAction(true)`
charges the selected start once, increments the token and does not pause.
For `chain-due-concurrent-` only, the instrumented Rust generator commits
the singleton SKIP start, transfer, cursor and exhausted budget together.
The held-reply owner swap checks a single target and unchanged run through
completion, duplicate callback and final Go read. This is not a mixed manual
backlog, multi-tick catchup or production admission change.

[Focused Actions run 52839621545](https://github.com/auenkr/temporal-rs/actions/runs/52839621545)
passed on `20caa1c2c` (PostgreSQL, one iteration). Go→Go, Go→Rust,
Rust→Go and Rust→Rust each logged `executions=1` with the same run ID
before and after resuming the old owner. The pre-swap and final Go checks
confirmed the deterministic hourly request and workflow IDs, zero remaining
actions from a budget of one, a single token increment and no pause. Each
target completed once and retained its original payload after callback replay.

## Consecutive hourly BUFFER_ONE actions

`scheduler_pending_hourly` migrates an empty invoker with two actions left
and a cursor one second before the previous UTC hour. Both firings are due
in one catchup range, so pinned Go generates both IDs with the **same**
pre-selection token. Only the selected leader consumes budget; the second
waits at attempt -1 across the held-reply ownership change. Completion sets
its desired time to the leader's close time and releases it for selection.
The scoped `chain-hourly-` path checks consecutive times and deterministic
identities even when completion sorting moves the waiting entry first.
This exercises a two-tick catchup, not two hours of wall-clock timer delivery.

[Focused Actions run 52844401849](https://github.com/auenkr/temporal-rs/actions/runs/52844401849)
passed on `8d6e2b103` (PostgreSQL, one iteration). Go→Go, Go→Rust,
Rust→Go and Rust→Rust all reported `skipped=0`, `executions=2`,
`ordered=true` and `payloads=true`. One action remained before and after
the swap and after first acknowledgment. Both completions left zero actions,
two token increments, no pause and no future actions on final Go Describe.
The second workflow history carried the first workflow's completion result.

## Separate generator timer deliveries

`scheduler_pending_timers` uses a real 20-second interval on the Actions
runner. The workflow time-skipping API does not provide a shared CHASM
scheduler clock. Unlike hourly catchup, each timer generates one action
with its own generation token. The first owner completes the first run and
persists the next wake before replacement. The new owner must see that wake
before its deadline. The third wake was armed before the second selection
exhausted the budget. Its delivery must advance both generator watermarks
without adding a third execution. Only `chain-timers-` in the instrumented
build admits this interval and two-action BUFFER_ONE fixture.

[Focused Actions run 52849144891](https://github.com/auenkr/temporal-rs/actions/runs/52849144891)
passed on `f2cb4e137` (PostgreSQL, one iteration). Go→Go, Go→Rust and
Rust→Go each delivered three distinct ticks 20 seconds apart. In both
cross-owner cases the first owner handled tick one and its replacement
handled ticks two and three. Remaining actions were 1, 0, 0. The final
tick advanced both persisted watermarks with the same two completed run
IDs, no extra token increment, zero skips and no further target execution.

`scheduler_timer_restart` isolates the remaining Rust→Rust case against
Go→Go. `SwapHistory` stops and starts History even for identical owner
types. Reuse the same timer and persisted-state assertions without adding
a third pair to the cross-owner scenario's three-minute timeout.

[Focused Actions run 52854496692](https://github.com/auenkr/temporal-rs/actions/runs/52854496692)
passed on `88c96f73a` (PostgreSQL, one iteration). Rust→Rust matched Go→Go:
remaining actions were 1, 0, 0. Rust handled the first tick at 22:59:40 UTC
on December 30, 2026. After restart it handled the persisted 23:00:00 wake
and the exhausted 23:00:20 wake. Both run IDs remained unchanged on tick
three, with no extra execution or token increment. Together with run
52849144891 this covers all four owner pairs for separate timer deliveries.

## Active leader at the next timer

`scheduler_timer_overlap` keeps the workflow worker stopped across the
History swap and second real wake. Pinned Go appends the new BUFFER_ONE
action, defers it at attempt -1 and does not charge it until selection.
The instrumented Rust generator now permits an acknowledged, callback-tracked
leader exactly one interval earlier, reusing the existing buffer processor.
The eval requires one execution and one remaining action before starting
the worker, then checks the deferred action's desired time against the first
close time and verifies the exhausted third wake.

[Focused Actions run 52858467467](https://github.com/auenkr/temporal-rs/actions/runs/52858467467)
passed on `bfd36925d` (PostgreSQL, one iteration). Go→Go, Go→Rust and
Rust→Go each reported `deferred=1 remaining=1 executions=1` at tick two.
After release the original run and one distinct successor completed with
no skips. The third wake advanced both watermarks without a third execution
or another token change. This covers BUFFER_ONE, not SKIP or a full slot
at the next arrival.

## Active restart and a full BUFFER_ONE slot

`scheduler_timer_full` restarts the same History implementation after tick
one while the workflow is still active. Tick two occupies the slot. Pinned
Go's `ProcessBuffer` includes the attempt -1 waiter before new arrivals,
so ticks three and four increment `OverlapSkipped` without selecting a new
start. Rust admits a transient third entry only for the instrumented timer
pair with an acknowledged leader, its original waiter and a later, unstarted
arrival. The existing buffer processor discards that arrival. The worker
starts after tick four; tick five checks the exhausted budget.

[Focused Actions run 52862647879](https://github.com/auenkr/temporal-rs/actions/runs/52862647879)
passed on `bf9af96e0` (PostgreSQL, one iteration). Go→Go and Rust→Rust
both retained the same active run and tick-two request through ticks two,
three and four. Skips progressed 0, 1, 2 while executions and remaining
budget both stayed at one. Release selected the original waiter exactly
once. Tick five retained both completed run IDs, zero budget and two skips
without another token increment.

## Queued waiter before cross-owner takeover

`scheduler_timer_queued` delays the History replacement until tick two
has durably deferred the waiter and armed tick three. Compare the complete
waiter protobuf immediately after takeover and again after each competing
arrival. Only this selector gets a five-minute timeout: its candidate runs
two five-tick sequences at 20-second intervals. Production guards and the
instrumented Rust scheduler are unchanged.

[Focused Actions run 52866632377](https://github.com/auenkr/temporal-rs/actions/runs/52866632377)
passed on `f345375f4` (PostgreSQL, one iteration). Go→Rust and Rust→Go
matched Go→Go. Each replacement saw the original active run and identical
tick-two waiter. Ticks three and four raised skips to one and two without
changing that waiter or consuming the remaining action. Release ran the
original waiter once. Tick five retained exactly two completed executions,
zero remaining actions and two token increments. The candidate took 210 s.

## BUFFER_ALL timer queue

`scheduler_timer_all` holds the first workflow active, snapshots two
deferred requests before switching History, and appends a third after the
swap. All three use the token after the first selection. Pinned Go defers
each without charging it, then reconsiders the queue on each completion.
Only its head starts; the rest stay deferred. The instrumented
`chain-timers-all-` fixture admits four consecutive 20-second actions and
checks generation identities even as completion sorting rotates the queue.
The eval checks FIFO order, predecessor close times, distinct run IDs,
exact target counts, budget, conflict token and an exhausted fifth wake.

[Focused Actions run 52871271018](https://github.com/auenkr/temporal-rs/actions/runs/52871271018)
passed on `eab0defe6` (PostgreSQL, one iteration). Go→Rust and Rust→Go
matched Go→Go: both queued requests survived takeover unchanged. Tick four
reported three deferred, three actions remaining, one execution and zero
skips. Release completed all four runs in nominal order with each successor
linked to its predecessor's close time. Tick five retained the same four
distinct run IDs, zero budget and four token increments. This verifies the
bounded timer fixture, not unrestricted production BUFFER_ALL schedules.

## BUFFER_ALL restart with excess waiters

`scheduler_timer_all_limited` separates four timer arrivals from a two-action
budget. Restart History with an active leader and two deferred requests,
then append another while one action remains. Go's `processBuffer` checks
`useScheduledAction(true)` at selection, not enqueue. After the last funded
run completes, excess automatic starts are discarded without another token
increment or overlap skip. Rust limits this admission to the instrumented
`chain-timers-all-limited-` fixture and retains the existing four-entry cap.

[Focused Actions run 52876224772](https://github.com/auenkr/temporal-rs/actions/runs/52876224772)
passed on `b8462ec2a` (PostgreSQL, one iteration). Rust→Rust matched Go→Go:
two waiters survived restart unchanged, and tick four added a third with
one action remaining. Both reported `queued=3 selected=1 discarded=2 skipped=0`.
Only the oldest waiter ran after the leader. Tick five retained exactly two
completed executions, no waiters, zero remaining actions and two token increments.

`scheduler_timer_all_mixed` uses the same excess-waiter fixture with Go→Rust
and Rust→Go candidates against Go→Go. The saved pre-swap FIFO head must be
the only waiter that obtains a run ID, both after release and after the
exhausted wake. The five-minute scenario timeout covers both real-time
sequences; the restart-only selector and production guards are unchanged.

[Focused Actions run 52880727217](https://github.com/auenkr/temporal-rs/actions/runs/52880727217)
passed on `932274adf` (PostgreSQL, one iteration). Go→Rust and Rust→Go
matched Go→Go. Both waiters survived takeover unchanged; tick four added
a third with one action remaining. The original FIFO head ran once and
both excess requests were discarded without overlap skips. Tick five
confirmed zero budget, two token increments, no queued work and exactly
two distinct completed executions. No Rust or production changes were needed.

## CANCEL_OTHER during a mixed History takeover

`scheduler_timer_cancel` holds the worker until the second owner records
the cancellation request. Pinned Go targets the original run through
`FirstExecutionRunId`, not an unqualified current workflow. The invoker
persists the cancel target and a deferred replacement. Acknowledging the
RPC clears the target but must not start the replacement: only the canceled
callback releases it. The instrumented `chain-timers-cancel-` case uses two
20-second actions. Check history for one scheduler cancellation request,
the canceled close and a subsequent replacement start, then an exhausted wake.

Run 52885260187 persisted the correct pair but Rust rejected the target
write because of its callback tree. The instrumented cancel handler now
checks the original run, target prefix, scheduler identity and reason,
then validates the single automatic standby callback before persisting.
Run 52889510983 reached replacement dispatch but its artificial one-second
UserTimer hit the separate CHASM write guard. Leave that guard intact:
the worker is held until cancellation is recorded, so the first task can
observe `ctx.Err()` directly. This does not cover arbitrary user timers.

[Focused run 52892512126](https://github.com/auenkr/temporal-rs/actions/runs/52892512126)
passed at `3865f9284` for Go→Go, Go→Rust and Rust→Go. Each recorded one
cancel request (event 3), one deferred start and one remaining action at
tick 2. Replacement started after canceled close by 12.46 ms (Go→Rust)
and 11.38 ms (Rust→Go). Tick 3 retained exactly two runs and zero budget.

## CANCEL_OTHER restart before cancellation closes

`scheduler_timer_cancel_restart` stops History after the cancellation RPC
is acknowledged (request event 3), with the worker still stopped and the
leader still open. This tests pending workflow cancellation, not an unsent
RPC. On restart, recheck the same leader, unchanged deferred request, one
execution and one remaining action before starting the worker.

[Focused run 52895846457](https://github.com/auenkr/temporal-rs/actions/runs/52895846457)
passed at `a1a341d7b`. Replacement started 17.59 ms after canceled close
on Go→Go and 19.05 ms after close on Rust→Rust. Both retained exactly one
cancellation request and two distinct runs through tick 3 with zero budget.
No production guard changes were needed.

## CANCEL_OTHER mixed takeover before cancellation closes

`scheduler_timer_cancel_pending` uses the same tick-2 barrier as the restart
case, unlike `scheduler_timer_cancel`, which swaps before the request.
[Focused run 52900031408](https://github.com/auenkr/temporal-rs/actions/runs/52900031408)
passed at `b6b274e23`. Go→Go, Go→Rust and Rust→Go each preserved the active
run and deferred request across takeover with event 3 already recorded,
one execution and one action left. The replacement started after canceled
close by 16.04, 12.68 and 10.85 ms respectively. Tick 3 confirmed a single
cancel request, exactly two distinct runs and no remaining actions.

## TERMINATE_OTHER mixed History takeover

`scheduler_timer_terminate` changes History after tick 1 with the target
worker stopped. Unlike cancellation, termination closes the leader without
worker participation. The instrumented `chain-timers-terminate-` path targets
the first run through History and maps its close to a terminated failure.
The callback releases the deferred start; RPC acknowledgment alone does not.

Run 52903818316 exposed a mistaken eval assumption: Go's
`applyCompletedRetention` puts the live replacement before the closed leader.
Assert this order before worker release, then compare in nominal order.
Check termination identity and reason, no cancel request, desired time equal
to close, and actual replacement start no earlier than close.

[Focused run 52905731702](https://github.com/auenkr/temporal-rs/actions/runs/52905731702)
passed at `3d87e8c81`. Replacement started 18.59 ms after termination
on Go→Go, 21.07 ms on Go→Rust and 17.78 ms on Rust→Go. All three retained
exactly two distinct executions and zero remaining actions through tick 3.
The new termination path is limited to the instrumented scheduler chain.

## TERMINATE_OTHER restart with a pending transfer

`scheduler_timer_terminate_restart` holds a PostgreSQL row lock on the
leader execution before tick 2. Stopping the workflow worker alone is
insufficient because History can terminate the leader without a worker.
Only the disposable Actions databases are eligible for this barrier.

Before and after killing History, while still holding the lock, verify
the original run is the sole termination target, the same replacement
is deferred, only one execution exists and one action remains. Match the
physical transfer to the live scheduler.execute task by transition and
offset. Release the lock before recovering History. The barrier proves a
pending durable transfer, not whether the first RPC reached the target.

[Focused run 52908867321](https://github.com/auenkr/temporal-rs/actions/runs/52908867321)
passed at `8c1fc742a`. Go preserved task 2097162 (PID 24309 → 24787);
Rust preserved task 2097168 (PID 31270 → 31882). The sole replacement
started 707.20 ms after termination on Go and 784.47 ms after termination
on Rust. Both retained exactly two distinct runs and zero remaining actions
through tick 3. No runtime or production guard changes were necessary.

## Automatic SKIP across mixed History owners

Manual SKIP triggers and singleton automatic starts do not exercise a due
timer while a previous execution is running. `scheduler_timer_skip` transfers
History after tick 1 and holds the target worker through tick 2. Require one
skip, no deferred start, one execution and one action still available. Release
the worker, recheck the same budget after completion, then use tick 3's
nominal time and the unchanged token to identify the next start. Tick 4
checks exhaustion. The instrumented `chain-timers-skip-` case accepts the
two-period gap only after one recorded skip and a completed leader.

[Focused run 52911889422](https://github.com/auenkr/temporal-rs/actions/runs/52911889422)
passed at `4e667cdad`. Go→Go, Go→Rust and Rust→Go all reported
`skipped=1 deferred=0 executions=1 remaining=1` at tick 2. Tick 3 consumed
the final action and tick 4 preserved the same two distinct run IDs with no
extra token change. Production guards are unchanged. ALLOW_ALL has separate
active scheduler coverage but concurrent mixed-owner timer starts were not
verified here.

## Automatic ALLOW_ALL with two live workflows

`scheduler_timer_allow_all` uses the public CreateSchedule path with
`scheduler-create.yaml` and production History, without the chain overlay.
ALLOW_ALL records recent actions rather than tracking completion callbacks.
Do not infer concurrency from those records alone: leave the private worker
stopped until both distinct scheduled targets report RUNNING with no close
time. Swap History after the first recorded start and before the second
15-second boundary. Recheck the first run and schedule ID, then verify
both workflow results and scheduled history attributes after worker release.
Observe one more boundary before checking the persisted execution count.

[Focused run 52916551760](https://github.com/auenkr/temporal-rs/actions/runs/52916551760)
passed at `592e93bcb` for Go→Go, Rust→Go, Go→Rust and Rust→Rust. Each
replacement process saw one action, one remaining and token 2. The two
concurrent runs consumed exactly two actions, with token 3, zero remaining
and no skips. The same two run IDs survived the exhausted boundary without
duplicates. Rust restart changed PID 32369 → 33521. No runtime or guard
changes were needed.

## Production activation boundary: tracked starts

Pinned Go resolves an unspecified policy to SKIP
(`go/chasm/lib/scheduler/internal/overlap.go`, ResolveOverlapPolicy).
ALLOW_ALL is not a substitute: it omits completion callbacks. Production
CreateSchedule in `temporal-history/src/handler/scheduler.rs` requires
`active::fresh`, whose period validator accepts only ALLOW_ALL. The mixed
SKIP eval uses migration plus eval-scheduler-chain, not public creation.

One transport dependency is removed: tracked scheduler.execute **transfers**
now use the WorkflowService injected by History's transfer executor and the
same start RPC helper as ALLOW_ALL. The separate outbound fixture still uses
its fixed destination. Namespace and queue restrictions, empty-run rejection,
ownership fences and revalidation of the exact request remain in place.

Do not enable tracked production schedules by changing the policy predicate.
The production dispatcher still rejects tracked transfers. New internal
callback registration in mutable_state/chasm.rs requires eval-scheduler-start;
callbacks/mutation.rs gates automatic token handling on eval-scheduler-delivery.
The chain path validates fixture-specific shapes and lacks general tracked
start retry/outcome handling. Activation needs trusted registration and
delivery, durable tracked retries and non-fixture selection together. The
separate UserTimer write failure in run 52889510983 also rules out claiming
general workflow support from the short completion fixtures.

[Focused run 52918979743](https://github.com/auenkr/temporal-rs/actions/runs/52918979743)
passed at `27f2019d9`. The configured Frontend log in 06-history-rust.log
matched the Go→Rust tick-3 run `8bb2eeb9-1c48-4a22-960a-251c88307334`;
07-history-rust.log matched the Rust→Go leader
`a4b61bf7-7d02-45e1-8980-f9ca261d91a0`. Both matched Go→Go: one skip,
one action left at tick 2, exactly two runs and zero budget through tick 4.

## Tracked callback registration across owners

Go's `common/callbacks/validator.go` checks the internal token's namespace
and nonempty business ID. Rust's existing ComponentRef decoder already
requires both IDs. On the sending side, after CHASM validates the persisted
task, reconstruct the sole expected Nexus callback from the task namespace,
scheduler business ID, exact run, root archetype and selected request ID.
Require equality before either tracked RPC. This checks the owner binding
without treating a workflow identity, schedule prefix or header as authority.

This does **not** authenticate arbitrary public starts. At the receiving
side `StartCallbacks::for_run` has event data and a request ID, not the
originating task. The new-registration feature gate remains. Production
activation still needs a trusted internal start path or an independently
verified pending-start lookup, along with the delivery and retry support
above. Do not infer trust solely from a well-formed internal URL or token.

[Focused run 52922908942](https://github.com/auenkr/temporal-rs/actions/runs/52922908942)
passed at `ce1aaf312` for Go→Go, Go→Rust and Rust→Go. The SKIP probe
uses the persisted workflow callback row independently of the invoker.
Before and after takeover it found exactly one request-keyed standby entry
with zero attempts. The same callback and registration timestamp survived
through tick 4 with one successful attempt, no duplicate and no backoff.
The mixed registrations were at 07:51:20.014422820 and 07:52:40.012857894 UTC.

## Receiver provenance and registration replay

See the [durable scheduler lookup assessment](scheduler-registration-lookup.md)
for the owner routing, dispatch validation and replay requirements.

There is no verified scheduler-origin field on the current start path.
Pinned Go's invoker_tasks.go sends a public StartWorkflowExecution. Frontend
validates the internal callback namespace and business ID, then forwards a
historyservice.StartWorkflowExecutionRequest (request_response.proto:67).
That message carries no scheduler dispatch attestation. Rust History's
workflow_methods! in handler.rs passes the decoded body to the engine.
The public identity, request ID and callback envelope are not proof that a
specific pending scheduler action authorized a new target.

Existing trusted cases cannot be reused for an initial registration:
mutable_state/callbacks/mutation.rs validates a persisted options-update
attachment or a prior run's standby callback on retry. Neither exists for
a new run. engine/start.rs builds new_run before checking request_ids on
the current-execution conflict. An idempotent response is evidence of an
existing start, not authorization to create a new one. Keep registration
gated until a server-only origin or owner-verified pending action binds the
namespace, exact schedule run, request and target across shards, with a
replay rule after the original action has been acknowledged.

The negative control uses a fresh target under the counted prefix and a
foreign namespace in the callback reference. Rejection here is by Go
Frontend, not proof of same-namespace provenance enforcement by History.

[Focused run 52927339532](https://github.com/auenkr/temporal-rs/actions/runs/52927339532)
passed at `db22a9c86`. Go→Go, Go→Rust and Rust→Go each returned
InvalidArgument for the foreign registration. Replaying the original target,
request ID and callback returned the original run. The immediate post-replay
read still found one target and one unchanged standby registration. Through
tick 4 there was one successful leader delivery and exactly two scheduled
executions with zero budget. No production defaults or guards changed.

## Durable tracked callback retry during a receiver outage

`scheduler_delivery_retry` uses the existing single-action Go seed and
pauses it after the tracked run starts. Unlike the V1 drain pre-send fault,
the runner overlays CompleteNexusOperationChasm on the receiver. Only the
first delivery owner gets the selected request ID; every matching RPC on
that process returns Unavailable before scheduler mutation. The replacement
has no fault. The initial retry interval is 20 seconds in the disposable
Actions config only; use the persisted deadline, not a fixed sleep.

Require attempt 1 in BACKING_OFF with a failure and a future deadline.
Compare the entire persisted callback across replacement before it is due.
The invoker must still contain only the original open action with no stored
result. Require success on attempt 2 no earlier than the original deadline,
then send a conflicting late completion and recheck the original result,
run and close time. Repeat after Go takeover and check one recent action.

[Focused run 52932617814](https://github.com/auenkr/temporal-rs/actions/runs/52932617814)
passed at `4d34da480`. Go→Go, Go→Rust and Rust→Go preserved the first
backoff with 11.43, 11.56 and 12.73 seconds left respectively. The receiver
logs show four Unavailable RPCs on each faulted Go owner and one on Rust;
transport retries are not durable attempts. Each case recorded exactly one
failed durable attempt and one success, one target and one unchanged result
after duplicate delivery. No runtime fix or production guard change was
needed. This does not exercise a lost acknowledgment after receiver commit.

## Tracked callback acknowledgment lost after commit

`scheduler_delivery_lost_ack` injects Unavailable only on the successful
return path of CompleteNexusOperationChasm, after the real receiver update.
The fault matches one request ID on the first History process, including
its transport retries. No production handler or default setting changes.

Before replacement, read the source callback in BACKING_OFF at attempt 1
and independently require the receiver's completed action and original
payload. Save the full completed BufferedStart. Require the same effect
and backoff on the new owner before the deadline. Wait for actual durable
attempt 2 to succeed before injecting a conflicting late completion.
Compare the action, close time, request, run and result again after Go
takeover. One effect does not imply only one transport invocation.

[Focused run 52935604201](https://github.com/auenkr/temporal-rs/actions/runs/52935604201)
passed at `f12ac358c`. The receiver logs showed four lost responses on each
Go source and one on Rust. Attempt 2 reached SUCCEEDED after the original
deadline by 9.61 ms (Go→Go), 14.67 ms (Go→Rust) and 9.18 ms (Rust→Go).
Each preserved the completed action already observed before replacement,
including its close time and payload. No pending retry or failure remained.
Final Go describe showed one completed recent action and no running target;
SQL confirmed one execution. No runtime fix was required.

## Terminal tracked callback failure

`scheduler_delivery_terminal` injects InvalidArgument before receiver
mutation for the selected request on the first History owner only. Pinned
Go's invocable_internal.go hides the internal RPC error behind a reference
ID. TransitionFailed stores a non-retryable application failure. Rust had
persisted the raw status string; the internal terminal branch now logs
the code and reference ID and stores only the opaque Go-style message.
External HTTP callbacks, retry policy and production admission are unchanged.

Check one FAILED callback, one attempt, no retry deadline and no logical
pure or side-effect tasks. Compare the full callback before takeover, after
takeover and at least 25 seconds after failure (runner initial interval
20 seconds). Recheck under Go. The target completed but the rejected
delivery must not update the scheduler's buffered action or last result.

[Focused run 52938595896](https://github.com/auenkr/temporal-rs/actions/runs/52938595896)
passed at `8e0265607`. Go→Go, Go→Rust and Rust→Go each logged one receiver
rejection and retained `attempts=1 tasks=0 effects=0` after 25 seconds and
the final Go restart. The Rust log's InvalidArgument reference
`121cc5e5-c2db-4fb8-a18d-950455b870f7` matched the persisted opaque failure.

## Repeated transient delivery errors: interval cap, not exhaustion

Pinned Go chasm/lib/callback/config.go sets a 1s initial interval, 1h
maximum interval, no expiration and no attempt limit. statemachine.go
passes zero elapsed time and the recorded attempt to ComputeNextDelay.
The exponential policy doubles, caps the interval, then jitters downward
by up to 20%. Rust's engine/callback.rs also disables expiration. Do not
turn reaching the maximum interval into a terminal failure.

`scheduler_delivery_repeated` overrides only the disposable Actions config
to 12s initial and 18s maximum. First fail once, replace History while
backing off, then fail twice on that owner. Check 9.6–12s then 14.4–18s
twice, a fresh opaque retryable failure on each attempt, stable registration,
no early retry and no receiver mutation. Replace History during the third
backoff with the fault removed. Require success on attempt four, clearing
the failure and deadline, and a single result after conflicting replay.
Rust previously stored raw RPC statuses for transient internal failures;
the same reference-ID handling now covers both internal error branches.

[Focused run 52941574890](https://github.com/auenkr/temporal-rs/actions/runs/52941574890)
passed at `acae60290`. Persisted delays in seconds were 11.380 / 16.242 /
15.677 for Go→Go→Go, 11.835 / 16.897 / 16.099 for Go→Rust→Go, and 9.704 /
16.804 / 16.696 for Rust→Go→Rust. All nine failures had distinct references.
Each fourth attempt succeeded with no remaining failure or retry timestamp.
Final Go rechecks retained one execution and the original payload. No
production policy, default or activation guard changed.
