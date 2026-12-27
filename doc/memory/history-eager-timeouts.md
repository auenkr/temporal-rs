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
