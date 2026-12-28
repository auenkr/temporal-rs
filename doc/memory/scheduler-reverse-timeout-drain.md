# Reverse BUFFER_ALL: natural blocker timeout

Isolated from cancellation on `a548d76a5`. Existing `scheduler_completion`
injects a timeout failure into `CompleteNexusOperationChasm`; it tests the
receiver, not a real run timer, callback scheduling or ordered V1 drain.

`scheduler_timeout_blocker: true` selects one timed-out schedule per lane
within `scheduler_to_workflow_drain`. The default controls remain unchanged.
Go seeds a one-minute run under a one-hour execution limit with no retry
policy. After export and takeover require a standby callback before the
deadline and zero deferred targets. No worker polls or closes the blocker.
Require a TimedOut history close at or after the run deadline (1ms precision),
RetryPolicyNotSet, no successor, and one successful callback delivery.

Pinned `go/service/history/workflow/mutable_state_impl.go:1029` maps that
close to `operation exceeded internal timeout` and empty TimeoutFailureInfo,
not the StartToClose failure used internally to calculate retry backoff.
Check the exact retained failure before and after handback, full invoker
including status and event close time, two deferred targets in enqueue
order with one open across handback, stable source and legacy ownership.

Baseline `52140907133` at `d2031ffe2`: pinned Go passed in 71085.9 ms.
Mixed History failed after 1m18.437063224s waiting for callback delivery;
the callback was still in standby, not in a failed delivery attempt.

Rust `engine/timers.rs::time_out_run` closes via
`time_out_workflow`, not workflow-task completion. The latter calls
`prepare_callback_workflow_task`; the timer path does not. The internal
callback invocation also lacks a timed-out event mapping on this base.
Candidate `1f28d85f7` prepares the validated callback in the terminal
timeout transaction only when there is no successor. The close guard admits
TimedOut only for internal scheduler callbacks. The invocation maps the
terminal close event to the exact Go failure above. No test assertion,
timer window or retry/cron successor handling changed.

Actions `52144091418` at `cc9950c35` passed `scheduler_to_workflow_drain`
once per lane: pinned Go 71528.8 ms, mixed History 73445.7 ms. Both saw
the standby registration before expiry, successful first-attempt delivery,
the exact retained timeout and ordered two-target drain across handback.

M2: after failed-blocker support `8b82591fc`, take Rust-only
`1f28d85f744ee323e3354801741b76c73637f48f`. For the optional comparison
port `01b954751` under `evals/` and the reusable workflow input and env in
`.github/workflows/evals.yml`. Preserve the cancellation controls when
merging the scenario switches. Omit the branch-specific caller and trigger
commits `d2031ffe2` and `cc9950c35`.

When combining with cancellation `493b82494`, retain both event mappings
and allow Failed, Canceled and TimedOut for the internal destination only.
The paired timeout probe does not exercise a whole-chain execution timeout,
external callback delivery or a retry successor.

## Combined M2 verification

[Actions 52269859355](https://github.com/auenkr/temporal-rs/actions/runs/52269859355/job/161643874394)
passed at `af0557a1a`. Standard Evals accepts `scheduler_timeout_blocker=true`
for manual and reusable calls with `scenario=scheduler_to_workflow_drain`
and one iteration. No branch caller was added. Go and Go → Rust → Go
each observed the standby callback before the deadline, TimedOut closure
without a successor, one successful first delivery and two completed targets
in enqueue order. Mixed History drained nominal 10:06:00Z then 10:05:59Z.
The internal guard retains Failed and Canceled alongside TimedOut.
The default non-timeout controls remain separate and were not rerun here.

## Natural timeout with a retry successor

M2 delta on `57df52dda` from `wip/m2-scheduler-timeout-retry`. Rust changes
are in `0dd5a6c6f1cd8bc2d880cd520e423280a2215215` alongside an Actions
format check. For the comparison take the eval changes from `7439d7e60`,
`9ff713eef` and `08f765283`, plus `scheduler_retry_blocker` in `evals.yml`.
The two branch-specific caller triggers can stay out of integration.

Use full history for the intermediate close. Pinned Go `6f1263af4` applies
`FixFollowEvents` to close-only responses for clients without follow support.
Runs 52147685819 and 52147896304 saw synthetic ContinuedAsNew there. The
initial 52147144161 was canceled by workflow concurrency. After the query fix,
[control 52150287519](https://github.com/auenkr/temporal-rs/actions/runs/52150287519)
at `6935563f1` on `wip/m2-scheduler-timeout-retry-control` passed Go. Mixed
History timed out awaiting the first close. In artifact `evals`, the Rust
History log for run `01a2b8cc-6f84-775b-87ca-266e57b57b7f` records timer
2097157 failing the CHASM write guard and entering the DLQ. A canceled
history stream was the downstream symptom.

Go `workflow/retry.go` inherits standby workflow callback specifications.
Rust validates the standby tree before the intermediate close and preserves
it without scheduling delivery. The retry start inherits the internal Nexus
callback including links and headers. The retry registration key belongs to
the new start request. The completion token still names the original buffered
workflow ID, checked along with namespace, exact scheduler run and archetype.
The backoff timer can schedule the retry workflow task with this standby tree.
Only the terminal timeout schedules the callback.

[Initial fix 52150234873](https://github.com/auenkr/temporal-rs/actions/runs/52150234873)
passed both lanes. At `08f765283139b0b9d8a826ec52903b762ba57bf3`,
[retry 52153817923](https://github.com/auenkr/temporal-rs/actions/runs/52153817923)
job 161270718529 and [no retry 52153817917](https://github.com/auenkr/temporal-rs/actions/runs/52153817917)
job 161270718521 passed Go and Go→Rust→Go History. Each lane ran once on
PostgreSQL. Two natural 60s run timers, 1s backoff, one-hour execution limit.
The first timeout reports InProgress with a linked attempt-two retry. At
start and 5s later both callbacks were standby, the original row, invoker
and retained result were unchanged and zero deferred executions existed.
The successor timed out with MaximumAttemptsReached and no further run.
Its sole callback succeeded on attempt one after terminal close. The original
callback remained unchanged after handback. Both targets started after close
and completed in enqueue order, with target one open across handback.

| History | Terminal close | First target start | Second target start |
| --- | --- | --- | --- |
| Go | 18:55:46.293510319 | 18:55:46.318572198 | 18:55:52.172091352 |
| Mixed | 18:58:05.599783659 | 18:58:05.622835035 | 18:58:13.214548973 |

Times are UTC on December 27, 2026. No Rust History task failure or DLQ
entry appeared in the final retry logs. Scope is one internal callback whose
scheduler key equals the workflow ID. No coverage for cron, external or
multiple callbacks, workflow-task failure retries, or callback delivery faults.

## Successful retry before its run timeout

M2 delta on `0e673b380` from `wip/m2-scheduler-retry-success`. Take the
`evals/` changes in `839d48d8fbff19a7cde3e98f2485432707503dd8`. Omit the
branch-specific caller change. Reuse `scheduler_to_workflow_drain` with
`scheduler_retry_blocker: true` and `scheduler_timeout_blocker: false`.
Both true still selects the double-timeout case. Prior success coverage had
no predecessor timeout. No production or integration branch changes.

[Actions 52156647668](https://github.com/auenkr/temporal-rs/actions/runs/52156647668)
job 161279757121 passed one iteration per lane on PostgreSQL with the same
pinned Go `6f1263af4` and only History swapped. After the first natural
timeout both callbacks stayed in standby with zero targets, unchanged invoker
and unchanged prior result at successor start and again 5s later. Poll only
attempt two and complete with a payload containing its run ID. Require the
same payload in the completed event and scheduler LastCompletionResult, no
failure or further successor, and one successful terminal callback attempt.

| History | Retry closed | Target one | Target two | Unused retry deadline |
| --- | --- | --- | --- | --- |
| Go | 19:18:50.296 | 19:18:50.599 | 19:18:56.225 | 19:19:45.928 |
| Go→Rust→Go | 19:21:09.571 | 19:21:09.594 | 19:21:17.141 | 19:22:05.284 |

Times are UTC on December 27, 2026. Both targets started after completion
and drained in enqueue order with the first open across handback. Five
seconds after the successor deadline, both lanes retained the exact original
standby and delivered callback states, successful result, expected invoker,
source and legacy ownership, and exactly two target executions. Rust History
logs showed no failed task or DLQ entry. The stale deadline passes under Go
after handback. This case does not trace its dequeue or inject delivery faults.

## M2 integration at e404e0394

The manual Evals workflow accepts scheduler_retry_blocker for
scheduler_to_workflow_drain. With retry enabled, leave scheduler_timeout_blocker
false for successful completion (52295049329) or set it true for natural
retry exhaustion (52295055035). Both passed on pinned Go and Go → Rust → Go
History with one iteration per lane. Each observed one successful callback
on attempt one and two ordered target completions after the retry closed.
The mixed successful retry closed at 12:42:14 UTC and remained stable past
the 12:43:10 deadline. The mixed timeout closed after the 12:44:02 deadline.
These focused runs cover one internal callback and one retry. The existing
four-outcome default selector and crash controls were preserved and were
outside these runs.

## First internal delivery fails after retry success

On `wip/m2-scheduler-retry-fault`, take the `evals/` and reusable
`.github/workflows/evals.yml` changes at `2b62cc295ae6932d41b6b47a244e43c0f676be0c`
on top of `4d08e2643`. Omit the branch caller. Select the successful retry
above with `scheduler_callback_fault: true`. Existing HTTP callback retries
and late duplicate probes do not exercise this internal client failure.

[Actions 52159686085](https://github.com/auenkr/temporal-rs/actions/runs/52159686085)
job 161289464059 passed one PostgreSQL iteration per lane. Only the disposable
runner sources were instrumented. For pinned Go `6f1263af4` and Rust the
first internal call carrying the retry-success payload returned Unavailable
before sending to History. Both used the ordinary error classification and
retry path with a 5s initial interval and jitter. Attempt one persisted a
failure and a future retry time. The same callback succeeded on attempt two
after that time and cleared the failure and next attempt fields.

| History | Retry closed | First target | Retry due | Callback succeeded | Second target |
| --- | --- | --- | --- | --- | --- |
| Go | 19:42:55.780 | 19:42:55.796 | 19:42:59.970 | 19:42:59.980 | 19:43:05.569 |
| Go→Rust→Go | 19:45:13.967 | 19:45:13.984 | 19:45:18.555 | 19:45:18.566 | 19:45:26.092 |

UTC December 27, 2026. V1 watches closure independently. Both first targets
started during callback backoff, after terminal closure. Gating them on
callback success would reject Go. Both lanes had zero targets during the
workflow retry, held the first target open across handback, and retained
exactly two ordered target executions, the run-specific result and unchanged
callback states five seconds beyond the unused deadline. Recovery occurred
before handback. This does not cover response loss after receiver commit,
restart during backoff, or arbitrary duplicate network delivery.

## M2 pre-send callback recovery

Actions 52302126347 saw Scheduled on mixed History after attempt one
left backoff. The failed attempt timestamp was still present. The fixture
incorrectly treated it as completed delivery. In fault mode, wait through
Scheduled at attempt one within the existing deadline. Still require the
persisted backoff, exact callback identity, success at attempt two after
the due time, stable result and two ordered completions.

Actions 52304590240 passed both lanes at 60e5829d5. Go delivered 10.7 ms
after the retry deadline and mixed History delivered 45.9 ms after it.
Both recorded one callback and two completed targets. Use the drain
scenario with scheduler_retry_blocker and scheduler_callback_fault true,
scheduler_timeout_blocker false. The injected Unavailable precedes send.
Recovery finishes before handback. This does not cover lost acknowledgments
after commit or require the first target to wait until callback recovery.

## Replace History during persisted internal callback backoff

`wip/m2-scheduler-backoff-handback` extends `1efb0373c`. Take the drain
scenario and reusable `evals.yml` from `903aef969f3e66479f78a71f0340eaab13963ceb`.
Omit the branch caller. Add `scheduler_backoff_handback: true` to the
retry-success fault configuration above. The earlier fault case replaces
History after recovery. This variant moves that replacement into backoff,
using a 25s initial interval with jitter only here. The persisted due time
bounds the swap. A missed deadline fails the scenario.

[Actions 52162448206](https://github.com/auenkr/temporal-rs/actions/runs/52162448206)
job 161298305256 passed once per PostgreSQL lane with Go `6f1263af4` and
only History swapped. After the first failure the V1 watcher found target
one. Before and after replacement, PostgreSQL showed the same callback
protobuf including failure and retry time, the unchanged invoker and one
target. Go completed attempt two after the original due time. The first
target retained its run ID through recovery. Only then did the harness
complete it to release target two. The exact retry result, callback states
and two total target executions survived the unused workflow deadline.

| History at replacement | Retry closed | Target one | Go ready and checked | Due | Delivered | Target two |
| --- | --- | --- | --- | --- | --- | --- |
| Go → Go | 20:06:31.291 | 20:06:31.317 | 20:06:36.954 | 20:06:54.437 | 20:06:54.450 | 20:06:54.694 |
| Rust → Go | 20:08:50.506 | 20:08:50.539 | 20:08:58.131 | 20:09:10.762 | 20:09:10.776 | 20:09:11.118 |

UTC December 27, 2026. This tests Go resuming a pending retry after a
pre-send fault. Rust takeover during backoff and response loss after
receiver commit remain separate cases. No production changes.

### M2 combined verification

[Actions 52323118478](https://github.com/auenkr/temporal-rs/actions/runs/52323118478) job 161822637226 passed at 0bc4136d8 on PostgreSQL, one iteration per lane. Use scheduler_to_workflow_drain with scheduler_retry_blocker, scheduler_callback_fault and scheduler_backoff_handback enabled, scheduler_timeout_blocker disabled and only History swapped. Go→Go preserved the retry due at 15:22:38.835 UTC across replacement at 15:22:20.110. Rust→Go preserved 15:24:56.753 across replacement at 15:24:40.731. Both retained the held first target and passed the second-attempt delivery and ordered start checks. This run covers a pre-send failure with Go taking ownership.

## Rust receives a pending internal callback retry

On `wip/m2-scheduler-backoff-rust` based on `b28131406`, take both scenario
files and reusable `evals.yml` in `f7cc2be9321c9f329cbdb790bcb3c3d438f75350`.
Omit the branch caller. Add `scheduler_backoff_rust: true` to the preceding
handback configuration. Each source fixture runs the unchanged all-Go
restart control before swapping the selected source to a fresh Rust process.
The source is the owner of terminal workflow closure and the first failed
attempt. Initial seeding and migration still use Go. No service changes.

[Actions 52165187284](https://github.com/auenkr/temporal-rs/actions/runs/52165187284)
passed on PostgreSQL with Go `6f1263af4` and one iteration per cell. Job
161307097087 used Go as source and 161307097362 used Rust. Times below
are UTC on December 27, 2026, truncated to milliseconds.

| Source fixture | Replacement | Target one | Replacement checked | Original due | Delivered | Target two |
| --- | --- | --- | --- | --- | --- | --- |
| Go control | Go → Go | 20:32:44.414 | 20:32:50.056 | 20:33:04.480 | 20:33:04.498 | 20:33:04.717 |
| Go | Go → Rust | 20:35:03.165 | 20:35:08.855 | 20:35:25.221 | 20:35:25.245 | 20:35:25.519 |
| Rust control | Go → Go | 20:29:29.016 | 20:29:34.636 | 20:29:53.592 | 20:29:53.607 | 20:29:53.804 |
| Rust | Rust → Rust | 20:31:47.365 | 20:31:54.931 | 20:32:07.946 | 20:32:07.964 | 20:32:08.186 |

All four preserved the failed callback, due time and invoker while the
first target stayed open. Attempt two succeeded after the original deadline.
The run-specific result and exactly two ordered starts remained intact past
the unused workflow timeout. This covers replacement before the retry is
due following a pre-send failure. It does not test a lost acknowledgment
after receiver commit or a replacement that starts with an overdue timer.

### M2 integrated Rust takeover

[Actions 52337160958](https://github.com/auenkr/temporal-rs/actions/runs/52337160958) passed at 938bcf788 with scheduler_backoff_rust enabled alongside scheduler_backoff_handback, scheduler_callback_fault and scheduler_retry_blocker. Timeout was disabled. Go→Rust job 161870868701 verified the pending callback at 16:45:23.422 UTC before its original due time of 16:45:40.751. Rust→Rust job 161870869081 verified it at 16:45:47.823 before 16:46:00.576. Both paired Go→Go controls passed. Attempt two preserved the expected result and the two ordered starts. Overdue startup and loss after receiver commit remain outside this comparison.

## Callback becomes overdue with History stopped

`wip/m2-scheduler-overdue` extends `6c32eaa7c`. Take the drain scenario
and reusable `evals.yml` delta through `c7feb2cbda50cd3000ec53569dabea5f11f7a893`
(includes `b6eabf960`). Omit the branch caller. Enable `scheduler_backoff_overdue`
with handback, callback fault and retry blocker true. Leave timeout blocker
and backoff Rust false. The overdue matrix includes both Rust receiver
fixtures plus the default Rust-to-Go case. Each has its own Go control.

[Actions 52170656405](https://github.com/auenkr/temporal-rs/actions/runs/52170656405)
passed six PostgreSQL executions with pinned Go `6f1263af4`. Stop History
three seconds before the persisted due time and require process exit before
that time. At least one second past due, read PostgreSQL while still offline.
Require the same failed callback including original deadline, unchanged
invoker and one target. RecoverHistory verifies the new binary. Attempt two
must succeed after launch. All six retained the exact result, same first
run and exactly two ordered targets past the unused workflow deadline.

| Job | History | Exited | Due | Launch | Delivered |
| --- | --- | --- | --- | --- | --- |
| 161324798735 | Go → Go | 21:14:17.544 | 21:14:20.512 | 21:14:21.586 | 21:14:21.687 |
| 161324798735 | Go → Rust | 21:16:37.214 | 21:16:40.136 | 21:16:41.207 | 21:16:41.298 |
| 161324798898 | Go → Go | 21:16:21.335 | 21:16:24.313 | 21:16:25.401 | 21:16:25.538 |
| 161324798898 | Rust → Rust | 21:18:39.451 | 21:18:42.145 | 21:18:43.237 | 21:18:43.362 |
| 161324798935 | Go → Go | 21:15:21.047 | 21:15:24.031 | 21:15:25.106 | 21:15:25.221 |
| 161324798935 | Rust → Go | 21:17:44.181 | 21:17:45.163 | 21:17:46.238 | 21:17:46.343 |

UTC December 27, 2026. Earlier [run 52168288410](https://github.com/auenkr/temporal-rs/actions/runs/52168288410)
at `b6eabf960` stopped immediately and launched five seconds past due.
Two Go controls recovered the callback but missed the second target within
30s. Job 161317121539 logged WatchWorkflow losing its History host and a
heartbeat deadline exceeded. Pinned V1 uses a 65s heartbeat timeout. The
third control drained after about 29s between completions, then its mixed
step was canceled by the next push. This suggests independent watcher timing
sensitivity. Long outages remain unresolved. The passing run narrowed only
the outage, retaining the 25s initial retry interval and all assertions.

### M2 integrated overdue takeover

[Actions 52352788089](https://github.com/auenkr/temporal-rs/actions/runs/52352788089) passed at 16ab45feb with scheduler_backoff_overdue, scheduler_backoff_handback, scheduler_callback_fault and scheduler_retry_blocker enabled. Go→Rust (161924496475), Rust→Go (161924496547), Rust→Rust (161924496029) and their three Go controls stopped before the deadline and launched at least one second after it. Each verified pending state offline, successful delivery on attempt two after launch, the exact result and two ordered starts. This short outage leaves the longer watcher disruption described above unresolved.

## Long-outage diagnosis with the original 30s assertion

[Actions 52173604025](https://github.com/auenkr/temporal-rs/actions/runs/52173604025)
at `2f047f81fc3671fdc37d234dd7c665e653369229` on `wip/m2-scheduler-watcher-diagnosis`
reproduced the timing failure from 52168288410. **All three jobs failed.**
The opt-in diagnostic lives on the source branch based on `8ed50e81b`.
To reproduce there, add `scheduler_long_outage: true`
to the overdue configuration. Stop immediately after observing pending state,
launch five seconds after the original due time, keep the 25s jittered initial
interval and the 30s deferred-start assertion. A missed assertion remains a
failure even if a subsequent diagnostic observation sees recovery. Run the
mixed fixture even after a failed baseline. M2 includes the opt-in comparison below.
The integrated short-outage gate remains unchanged.

Pinned Go `6f1263af4` uses a 65s heartbeat timeout and 1s initial retry
interval for the V1 long poll in `go/service/worker/scheduler/workflow.go`.
The original Worker logs showed loss of History and a heartbeat RPC deadline.
The reproduction captured PostgreSQL activity event 19 (WatchWorkflow) on
attempt one while offline. In **every** lane its next started event recorded
attempt two with `activity Heartbeat timeout`. It started 66.0–67.1s after
the persisted heartbeat. The second target followed 15–21ms later. The
earlier event 8 watches the blocker and is a separate activity.

| Job | History | Last heartbeat | First drain logged | Watcher retry | Target two | 30s |
| --- | --- | --- | --- | --- | --- | --- |
| 161334213612 | Go → Go | 21:38:15.649 | 21:38:53.035 | 21:39:22.652 | 21:39:22.669 | pass |
| 161334213612 | Rust → Go | 21:40:40.190 | 21:41:15.562 | 21:41:47.192 | 21:41:47.209 | fail |
| 161334213895 | Go → Go | 21:37:57.997 | 21:38:36.695 | 21:39:04.998 | 21:39:05.015 | pass |
| 161334213895 | Go → Rust | 21:40:22.583 | 21:40:58.453 | 21:41:29.129 | 21:41:29.150 | fail |
| 161334214029 | Go → Go | 21:38:12.063 | 21:38:45.936 | 21:39:19.065 | 21:39:19.081 | fail |
| 161334214029 | Rust → Rust | 21:40:36.753 | 21:41:12.300 | 21:41:42.758 | 21:41:42.778 | fail |

UTC December 27, 2026. The test starts its 30s clock after draining target
one. Earlier completion leaves more of the independent heartbeat interval
outstanding. The failing Go control waited about 33.1s, longer than any mixed
lane. Both Rust receivers had already recorded the heartbeat timeout and
queued attempt two at the cutoff. The failing Go receivers were still on
attempt one. All six recovered the internal callback on attempt two, retained
the exact result, and eventually completed precisely two ordered targets.
This sample shows a shared timing boundary and no distinct Rust failure
mechanism. It does not establish identical latency distributions or a passing
long-outage gate. Keep this diagnostic separate from required green checks.

## Compare recovery at equal persisted heartbeat ages

`wip/m2-scheduler-heartbeat-comparison` on `786da25a9`, tested
`612bb2c67562c9e327bd5e4d6d3e7fbb80f1719c`. Use the long-outage inputs
above with scheduler_callback_fault, scheduler_backoff_handback,
scheduler_backoff_overdue and scheduler_retry_blocker enabled for one iteration. The branch caller is omitted.

Use the unique offline WatchWorkflow activity's last persisted heartbeat as
zero and its scheduled event ID to select the retry in legacy history.
Require attempt two with a heartbeat timeout, no start before the stored
65s limit, and target two no earlier than the retry. Write nanosecond
observations only after the exact result, callback, ownership, target count
and ordered drain checks. The paired Actions step compares both lanes at
the union of their timeout, retry and target ages. These transitions cover
every interval where their observed states differ. This is deterministic
replay of event times, not synchronized execution or a latency tolerance.
The long outage, immediate first-target completion after verification and
original 30s assertion are unchanged. A miss still fails the job.

[Actions 52176171030](https://github.com/auenkr/temporal-rs/actions/runs/52176171030)
**failed the strict gate**. All three comparison steps passed. Each job ran
a pinned Go restart and one candidate on PostgreSQL. Ages in seconds.

| Job | History | Strict wait begins | Watcher retry | Target two | Strict 30s |
| --- | --- | ---: | ---: | ---: | --- |
| 161342597057 | Go → Go | 39.090612 | 66.998762 | 67.025309 | pass |
| 161342597057 | Rust → Rust | 38.257961 | 67.002384 | 67.033448 | pass |
| 161342597393 | Go → Go | 43.060115 | 66.999032 | 67.022225 | pass |
| 161342597393 | Go → Rust | 36.527486 | 66.965511 | 67.003443 | fail |
| 161342597419 | Go → Go | 39.989325 | 67.002652 | 67.021373 | pass |
| 161342597419 | Rust → Go | 30.941283 | 67.001252 | 67.018980 | fail |

Candidate target ages differed from paired Go by +8.139ms, −18.782ms and
−2.393ms respectively. Both misses started the strict clock earlier and
reached target two slightly earlier in heartbeat time than their controls.
All six recovered in order. One observation per lane cannot establish
latency equivalence or rule out differences in first-target completion.

The [watcher timing audit](scheduler-long-outage-budget.md) compares the 30-second cutoff with the persisted retry and second target start in each lane. Both cross-language misses occurred before the retry started.
