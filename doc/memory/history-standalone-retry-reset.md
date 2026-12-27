# Reset during standalone retry backoff

`t3/history-standalone-retry-reset` from `c2398281f`, verified at
`ea013d83cd2c4c77a63de36e08cb8ecc5211402c`. Actions `52133253973` passed
4/4: Go→Go `161204827256`, Go→Rust `161204827311`, Rust→Go `161204826884`,
Rust→Rust `161204827161`. Rust jobs checked formatting, five standalone retry
tests and locked server build. `standalone_retry`, `RETRY_OUTCOME=reset`,
disposable PostgreSQL, pinned Go `6f1263af4e13f70502187053004d4680d582e043`
peers except History, standalone operator commands enabled in the fixture.

The receiver resets a persisted scheduled attempt 2 before its 40s deadline.
Go `resetImmediately` and `applyReset` rewind the count but advance the stamp.
Rust previously returned Unimplemented. Retain the last failure, clear the
retry interval and source, record the reset ID, and enqueue immediate dispatch.
Replaying the same ID before pickup must not schedule another attempt.

Both mixed runs scheduled within the first reset RPC and started more than 38s
before the old deadline. SQL count/stamp/started stamp changed from 2/2/1 to
1/3/3. The old token also says attempt 1, but failed with NotFound before and
after the original and duplicated (+2s) timers. No extra delivery or CHASM
row change through old due +7s. The new token completed with the expected
result. A Rust unit test also exercises both old callbacks before pickup.

Default scheduled retry reset only. No claim for running or paused reset,
jitter, heartbeat clearing, option restoration, schedule-to-start timeout
recreation, physical timer deletion, or a concurrent reset/pickup race.

## Reset after pausing, across a History restart

`t3/history-standalone-retry-reset-paused` from `0ee153359`, verified at
`d4b96c0141d1bc161cc54fabad37bd40c2424c80`. Actions `52135502758` passed 8/8
with the same pinned Go and disposable database. Rust jobs passed formatting,
six focused tests and the locked server build. Job IDs in Go→Go, Go→Rust,
Rust→Go, Rust→Rust order:

- `reset-resume`: 161212007779, 161212008078, 161212008166, 161212008079.
- `reset-keep`: 161212008044, 161212008065, 161212008038, 161212008088.

The issuer pauses attempt 2 at stamp 3. The receiver resets before the original
40s deadline. Both options clear retry interval/source, preserve the last
failure and rewind to attempt 1. With KeepPaused false, dispatch occurs within
the reset RPC and pickup persists stamp/started stamp 4/4 before the old due
time. With KeepPaused true, LastAttempt has no dispatch timestamp and stamps
4/1. Polling stays quiet through due +7s including the +2s duplicate. Explicit
unpause schedules within that RPC and pickup persists 5/5. A delayed replay of
the same reset ID cannot re-pause it. Both paths reject the old attempt-1 token,
observe no duplicate for at least five seconds while the new task is open,
and complete with the fresh token. No evidence for running resets, jitter,
option restoration, heartbeat clearing, or concurrent pickup races.

## Running reset and deferred heartbeat clearing

`t3/history-standalone-retry-reset-running` from `d12e29aa3`, verified at
`34935988d0253071c32507a9341eadd4803b037a`. Actions `52138731537` passed 8/8
with the same pinned Go and disposable database. Rust jobs checked formatting,
six retry unit tests and locked server build. Job IDs in Go→Go, Go→Rust,
Rust→Go, Rust→Rust order:

- `reset-retain`: 161222382976, 161222382916, 161222382923, 161222382566.
- `reset-clear`: 161222382876, 161222382795, 161222382803, 161222382830.

The issuer records a heartbeat on eager attempt 1, requests reset and stops.
The receiver sees Started and the original details. Same-ID replay succeeds;
a competing ID with the opposite option gets FailedPrecondition, `cannot
reset an activity with a pending reset`. The original token's next heartbeat
stores a new checkpoint and reports ActivityReset without cancel or pause.
No replacement is delivered during the three-second pre-yield poll.

Worker failure consumes the reset rather than waiting for the 40s policy.
Describe and SQL LastHeartbeat agree: both retain count 2; ResetHeartbeat
clears details and recorded time only on yield, otherwise the latest checkpoint
survives. The replacement poll carries the corresponding details, attempt 1,
stamp 2, and dispatch time inside the failure RPC. SQL confirms 1/2/2. The old
token gets NotFound, CHASM rows stay unchanged and another poll stays quiet
through failure acknowledgement +45s. Only the fresh token completes the run.
This covers failure yield, not timeout yield, option restoration, pending pause,
or races between a reset and simultaneous worker commands.

## Success wins over pending reset

`t3/history-standalone-retry-reset-success` from `00fe972ab`, verified at
`189a9041e1a2a760293e7280fb114d20beb02952`. Actions `52140411417` passed 8/8
using the same pinned Go, disposable PostgreSQL and History-only swaps. No
runtime changes. Jobs in Go→Go, Go→Rust, Rust→Go, Rust→Rust order:

- `reset-success-retain`: 161227804590, 161227804173, 161227804453, 161227804492.
- `reset-success-clear`: 161227804381, 161227804425, 161227804489, 161227804483.

Go TransitionCompleted accepts RESET_REQUESTED. Unlike failure, success does
not apply deferred heartbeat clearing. The original worker completed attempt 1
after its second heartbeat signaled reset. With either ResetHeartbeat value,
Describe returned Completed, the exact result and the second checkpoint;
SQL LastHeartbeat retained the details, exact timestamp and count 2. Replaying
completion returned NotFound. A 45s poll spanning the 40s retry interval
returned no replacement, and all CHASM rows remained byte-identical. This is
a bounded observation, not a concurrent completion/reset race or timeout test.

## Cancellation supersedes pending reset

`t3/history-standalone-retry-reset-cancel` from `9c9f336ed`, verified at
`a3d989d5ba3691dba2660c08ab6b00456a6d4163`. Actions `52143204541` passed 8/8
with the same pinned Go, PostgreSQL and History-only swaps. Rust jobs checked
formatting, six focused tests and the locked server build. Job IDs in Go→Go,
Go→Rust, Rust→Go, Rust→Rust order:

- `reset-cancel-retain`: 161236727365, 161236727568, 161236727381, 161236727067.
- `reset-cancel-clear`: 161236727455, 161236727397, 161236727430, 161236727531.

After restart the original worker sees reset on heartbeat 2. RequestCancel
supersedes it. The old reset ID replays successfully; a different ID now gets
FailedPrecondition `cannot reset an activity with a pending cancellation`
instead of Rust's unported reset path. Heartbeat 3 reports cancellation only.
SQL root shows CancelRequested, the cancellation request ID and no deferred
clear or restore flag. The original worker acknowledges with distinct details;
Describe returns Canceled with requester identity, reason and worker payload.
Both options preserve heartbeat 3, its timestamp and checkpoint in Describe
and SQL. The same cancellation ID succeeds after closure. After that replay,
worker replay returns NotFound and CHASM rows remain byte-identical through a
45s poll without delivery. This tests ordered requests, not simultaneous races
or a second restart after closure.

## Natural start-to-close timeout during pending reset

`t3/history-standalone-retry-reset-timeout` from `15b577406`, verified at
`fb09fa4604e8f00aac5ee5084a1500613da4b16d`. Actions `52146035789` passed 8/8
on the same pinned Go, PostgreSQL and History-only swaps. Rust jobs checked
formatting, seven focused tests and the locked server build. Job IDs in Go→Go,
Go→Rust, Rust→Go, Rust→Rust order:

- `reset-timeout-retain`: 161245770129, 161245770177, 161245770176, 161245770117.
- `reset-timeout-clear`: 161245769753, 161245770161, 161245770104, 161245770082.

No worker failure or clock injection. Eager attempt 1 has a 25s start-to-close
timeout, maximum attempts 2 and a 40s retry interval. Rust previously skipped
this timer for retryable policies and ignored ResetRequested on expiry. Arm a
missing timer from the original start when accepting reset, not from reset or
restart. On timeout record the same StartToClose failure as Go without embedded
heartbeat details and reuse deferred reset dispatch. Clear spent attempt timers.

Dispatch equaled the previous completion time, no earlier than the original
deadline; poll had to return within 20s of that deadline, before ordinary retry.
Go→Rust clear dispatched 3.85ms after due, Rust→Go retain 2.83ms (observations,
not guarantees). SQL, Describe and poll agreed on clearing versus retaining the
second checkpoint; total heartbeat count stayed 2. Replacement count/stamps
were 1/2/2. Old token failed NotFound, no CHASM change or duplicate over 5s,
fresh token completed, then no delivery through dispatch +45s. Unit coverage
also checks early and duplicate timer callbacks. This is initial eager attempt
start-to-close expiry, not heartbeat expiry, schedule-to-close or repeated resets.

## Natural heartbeat expiry during pending reset

`t3/history-standalone-retry-reset-heartbeat` from `ad8ad2765`, tested
`84b0fb9d9389be3b9b335e2e694961d44118f2bf`. Actions `52150240733` passed
8/8 with pinned Go and PostgreSQL, swapping only History. Rust jobs passed
formatting, eight focused tests and locked server build. Go→Go, Go→Rust,
Rust→Go, Rust→Rust jobs respectively:

- `reset-heartbeat-retain`: 161259230497, 161259230731, 161259230828, 161259230890.
- `reset-heartbeat-clear`: 161259230858, 161259230791, 161259230824, 161259230717.

With maximum attempts 1, a 25s heartbeat and 2m start-to-close, reset still
replaced the eager attempt. Renew after takeover; the original deadline +2s
still showed Started with checkpoint 2. Require dispatch at or after checkpoint
2 +25s, pickup by due +20s and exact Heartbeat timeout without nested details.
Go→Rust clear dispatched 3.36ms after due and Rust→Go retain 2.01ms (samples).
SQL, Describe and poll agreed on checkpoint retention or clearing, total count 2,
replacement attempt/stamp/started stamp 1/2/2. Stale failure returned NotFound
without CHASM mutation; fresh completion succeeded, no duplicate through +45s.

Run `52148093907` at `e87bbdb8c` also passed all four Go-origin cases with
maximum attempts 2. Rust can renew this imported pending reset despite the
ordinary timeout policy guard. Rust-origin starts with retryable heartbeat
timers still return Unimplemented before reset; do not remove that guard until
ordinary retryable heartbeat expiry is supported. No repeated reset coverage.

## Retryable eager heartbeat starts and replacement expiry

`t3/history-standalone-retry-heartbeat-start` from `f150837d4` supersedes the
eager startup limit above. Actions `52156689072` at
`36957f7cd68acc1ed44db626878860d00b8dccc3` passed 12/12 (PostgreSQL, pinned Go
peers, only History swapped; Rust fmt, eight focused tests and locked build).
Go→Go, Go→Rust, Rust→Go, Rust→Rust job IDs:

- `reset-heartbeat-two-retain`: 161279891370, 161279891334, 161279891261, 161279891446.
- `reset-heartbeat-two-clear`: 161279890914, 161279891427, 161279891593, 161279891559.
- `heartbeat-exhaust`: 161279891289, 161279891520, 161279891368, 161279891472.

Both reset options now run with two allowed attempts, using the same renewal,
checkpoint, stale token and duplicate checks as above. Reset overrides ordinary
backoff; Go→Rust clear dispatched 4.44ms after the renewed deadline in this run.
Without reset or a worker heartbeat, attempt 1 expires after 25s, the next
dispatch is exactly 40s after completion, and restart plus a duplicate timer
preserves that SQL deadline and count/stamp/started stamp 2/2/1. Pickup advances
to 2/2/2. Arm a new heartbeat timer from pickup, not the previous completion:
CompleteTime still describes the prior attempt. Validate active stamps instead.
Attempt 2 expires after another 25s with MaximumAttemptsReached and no third task.

In `52155096906` both final Go owners nested the prior timeout as Cause while
both final Rust owners omitted it. Compare the complete chain in LastFailure
and Outcome. Stale worker probes must still use application failures, otherwise
Frontend rejects them before token validation (`52153146654`). Integrate with
the promoted branch by retaining its passive timer materialization alongside
this active expiry path and reset override. This matrix does not test promotion,
non-eager retryable starts, ordinary retryable start-to-close or repeated resets.
