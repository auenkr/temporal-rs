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

Corrected projection baseline 52115780941 job 161148957213 at 1d030ef6a
reached late completion for both Go cases, so both exact timeout payloads
passed. Each stale completion returned `activity not found for ID: <id>`.
The fixture incorrectly applied grpc/status.Code to the SDK's typed error.
Pinned Go `service/history/chasm_engine.go:1652` constructs a Temporal
NotFound for the activity business ID. Compare `serviceerror.ToStatus(err)`
against the full status proto from `serviceerror.NewNotFound` with that exact
message, including the NotFoundFailure detail. Keep both Describe projections,
the renewed heartbeat deadline, and post-rejection state checks. This is a
second fixture correction, not a Rust timeout result. Candidate 52115914177
used the old late-completion check; do not use it as corrected evidence.

## Verified paired result

Coordinator confirmed [Actions 52116647335](https://github.com/auenkr/temporal-rs/actions/runs/52116647335)
passed at c809d3baca166e7aa7011f8746db1e1d7920b374. Both pinned Go History
and Rust History with Go peers passed StartToClose and Heartbeat exactly
once each. Each reported attempt 1, MaximumAttemptsReached and stale NotFound.
The successful gates include exact failure and checkpoint payloads, the
renewed heartbeat deadline, optional fields present then omitted, the full
late-completion status proto and unchanged terminal outcome, close time and
transition count. Neither earlier fixture failure established a Rust failure.
This run did not exercise retry dispatch or the merged retry branch.

## M2 handoff

The fixture-only handoff has a manual caller and no branch trigger. Candidate
c809d3ba uses the same assertions and reusable workflow. `t3/history-standalone-retry`
at f4205c6c9 already contains the timer route, the single-attempt guard and
the independent last-failure projection. It tries retry dispatch first and
expiry second under one lease. Do not reapply either production pick to that
tree. On plain 7caa31420 use a4636961 then 92fc81cb before the fixture pick.
The fixture pick is b8f31ad81b4be2e57107a8bcd9cd0ad863d1bc4f; its evals
and reusable workflow are identical to the passing candidate. Apply this
evidence-only commit last. No need to pick the verification branch trigger.
