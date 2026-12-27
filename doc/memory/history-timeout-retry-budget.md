# Insufficient retry budget after standalone timeout

Original `52122741538` at `b4bee6274` predates the admission fix. Corrected
jobs use the shared M7 dispatch without a swap. Existing workflow-activity
expiration probes and the Rust equality unit test do not cover this paired
standalone API path.

Attempt one times out after six seconds (heartbeat with checkpoint, or
start-to-close). A ten-second retry delay exceeds the remaining portion of
the fourteen-second schedule budget despite a two-attempt policy. Require
closure before the overall deadline, no retry schedule and retry state Timeout.
Pinned Go `applyTimedOut` records the actual per-attempt timeout as LastFailure
but reports ScheduleToClose with the insufficient-budget message as outcome.
Both include the checkpoint if present and neither has a previous cause.

Reject late completion, poll the unique queue from before the rejected due
time until five seconds past it, then compare the terminal projection and
persisted CHASM rows. This is a bounded delivery observation, not proof of
permanent absence. No ownership swap or failure-driven retry is exercised.

## Terminal stability diagnostics

`52123298021` on `d008686d6`: both Rust jobs passed. Go jobs `161172919766`
and `161172920025` reached the post-poll response comparison and failed
before the original SQL comparison. This establishes no SQL difference yet.
Go `chasm/lib/activity/responses.go` projects `StateSizeBytes` from
`chasm/context.go`'s `GetApproximatePersistedSize`, not a stored counter.
The isolated comparison logs changed fields and SQL column names immediately
after stale completion and after polling, including before/after sizes and
record versions, without printing payloads. Only positive-to-positive size
drift is tolerated, conditional on exact equality of the outcome, all other
Info fields, every execution column and every CHASM node column.

## Confirmed scope

[Diagnostic run 52125827056](https://github.com/auenkr/temporal-rs/actions/runs/52125827056)
at `7db68baa4` passed all four jobs. Go StartToClose job `161181015319`
reported exactly the following both after-stale and after-poll:
`info=[state_size_bytes:982->1007] outcome=[] sql=[] version=3->3`.
The 25-byte difference was already present after stale completion; polling
introduced no further drift. Neither the terminal outcome nor persisted
execution/CHASM columns changed. Go Heartbeat job `161181015397` reported
`info=[state_size_bytes:1079->1104] outcome=[] sql=[] version=4->4` at both
stages. Both Go cases therefore showed only a positive size estimate change,
not a persisted mutation. Rust Heartbeat reported `info=[] outcome=[] sql=[]
version=4->4` and Rust StartToClose `info=[] outcome=[] sql=[] version=3->3`
at both stages. These are within-owner checks; no absolute size parity is claimed.
M2 should use `evals/cmd/evals/activity_timeout_budget.go` from `7db68baa4`
instead of `d008686d6`. The production code is identical at both revisions.
Keep the caller manual-only; the branch push trigger is verification-only.

At Go `6f1263af4e13f70502187053004d4680d582e043`, `chasm/lib/activity/responses.go:255`
projects `executionInfo.ApproximateStateSize`; `chasm/context.go:226` obtains
it from `GetApproximatePersistedSize`. `service/history/workflow/mutable_state_impl.go:2786`
returns an in-memory estimate plus applicable buffered events. On load, lines
606–609 add each CHASM key length and serialized node size. Cache release
can clear the context on errors (`service/history/workflow/cache/cache.go:403`).
Recomputation is consistent with this observation, not a demonstrated cause
of the exact 25-byte delta. Do not hard-code that delta or normalize other fields.
