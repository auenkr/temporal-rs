# Eager standalone activity timeout comparison

Base 7caa31420, pinned Go 6f1263af4, disposable PostgreSQL. Only History
changes. `history_eager_timeouts` uses maximum_attempts=1, a 60s schedule
limit and independent StartToClose and Heartbeat cases. The latter records
a checkpoint halfway into a four-second heartbeat window and requires close
no earlier than the renewed deadline. Both cases require a linked eager run,
attempt 1, terminal timeout failure, maximum-attempts retry state and a late
completion rejected without changing the outcome, close or transition count.

Baseline 52114822712 job 161145884806 at 51397095f failed the Go control.
Heartbeat elapsed 4.002697131s after checkpoint, MaximumAttemptsReached,
checkpointMatch=true, lastFailureMatch=false. This was a fixture mistake,
not a Rust result. Pinned `go/chasm/lib/activity/responses.go` gates
Info.LastFailure on IncludeLastFailure independently of IncludeOutcome.
`statemachine.go` records the timeout on LastAttempt, including heartbeat
details; `attempt.go` sets message `activity <kind> timeout` without a source.
Request both optional fields and compare exact failure protos, then omit both
and check that Outcome is still complete. Do not infer Rust behavior from
the original failed control.

## Candidate and integration

The corrected baseline is 1d030ef6. Apply the shared activity timer route
a4636961 and projection fix 92fc81cb once. The verification branch uses
equivalent cherry-picks and a branch-only trigger; do not integrate the trigger.
Only one branch in `process_chasm_timer` routes the activity archetype. The
retry owner can put `dispatch_standalone_retry` before `expire_standalone`
under the same run lease, owner check and UpdateCurrent write. Scheduled,
closed and retryable activity runs do not expire in this implementation.

Persist the two task types from pinned Go `chasm/lib/activity/library.go`
as sorted root pure tasks, using attempt stamp payloads and physical ChasmPure
timers. A heartbeat replaces the logical deadline in the checkpoint write.
The old wake cannot expire the new deadline. Check the actual attempt stamp
and latest heartbeat and remove only these two task types on terminal writes.
Do not add polling-time expiration. No retry dispatch, schedule timeout,
general standby timer recovery, or process-restart verification is claimed.

## Paired verification ledger

- Corrected control 52115780941, job 161148957213, 1d030ef6a: pending.
  This still runs the original Rust implementation from 7caa31420.
- Candidate 52115914177, 1b8cbf4de: pending. Same Go control, same evals
  and same reusable workflow; only the caller branch filter differs in CI.
  The production diff is a4636961 plus 92fc81cb (equivalent to 9d634198d
  plus 4f1778b75, do not apply both pairs).
- Require separate StartToClose and Heartbeat lines with attempt 1,
  MaximumAttemptsReached and stale NotFound on each owner. A green Go step
  alone does not establish Rust behavior. Shared timer routing and projection
  picks have been communicated to the retry owner.
