# Activity validation order and forced completion before poll

Comparison-only branch based on `03f2c4a01259c036b22397209cc8419968fb497f`.
No Rust changes in this probe. `history-activity-force.yml` calls the paired
runner once for `history_activity_force`: fresh PostgreSQL databases, pinned
all-Go baseline then Rust History with the same Go peers. Inspect the
`activity-force` lines and full status differences in the scenario error.
The probe accumulates validation failures so one error cannot hide a second.

Go `updateactivityoptions/api.go` rejects restore plus a nonempty mask first,
then missing options on the non-restore path. An explicit ID is collected
before mask validation but resolved afterwards. With options and no mask,
an unknown ID therefore yields InvalidArgument, whereas a type matching no
activities yields NotFound. A valid mask plus an unknown ID yields NotFound.

No activity poll is issued. Heartbeat, cancellation and a scheduled-token
completion should fail with ErrActivityTaskNotFound. Verify the scheduled
row still has attempt one, no start and its original timeout. Only completion
by ID may synthesize a start. The run ID is omitted, as supported by Go's
`SetActivityTaskRunID`. Assert start identity, empty request ID, attempt,
event links, result, follow-up workflow task and removal of the activity.
Replay with a different result before and after Go takeover must not overwrite
the original. A rejected force call skips the dependent success checks.

## Paired evidence and correction

Run `52060835130`, job `160973235175`, on `bd59e5dc` passed all-Go including
both replay checks. Rust returned NotFound instead of InvalidArgument for
`unknown-id-no-mask`, and task NotFound instead of success for `by-id-completion`.
Rust replay and takeover were consequently untested. The other reported
validation and unstarted controls matched.

`t3/history-activity-force-fix` keeps the fixture unchanged. Only explicit ID
selection defers lookup past a missing mask; type/all still need a match.
By-ID completion alone can bypass the started check, not version validation.
Use the normal mutable-state start with caller identity, empty request ID and
no clock, then read the resulting started ID before normal completion in the
same transaction. A retryable activity may use a transient start internally.
The paired rerun must verify persisted event links, result and Go takeover.
No public oversized-payload variant or start-cache follow-up is included.

## Retry backoff and stale tokens (branch t3/claude-history-activity-retries)

The scenario now also fails a first attempt with a one-hour retry interval and
then uses the by-ID token during backoff. Go rejects heartbeat and failure
(the second attempt is not started) but completes: the fabricated start has
attempt two, the retained failure, the caller's identity and no request ID.

Tokens for event six, the next event ID, exercise Go's ErrStaleState. Rust
returned Unavailable "stale state" for heartbeat, failure and cancellation,
without reading the database again. `running_activity` in `activity_failure.rs`
now serves start, heartbeat, completion, failure and cancellation: it reloads
once, then returns Unknown with Go's text. An actually divergent cache is not
injected, so the paired probe covers the final status, not a successful reload.

`history-activity-retry-parity.yml` runs rustfmt, Clippy, the History tests and
the start, force, by-ID and terminal comparisons from one build.

Run `52585323110` on `7bc1ea189`: the start, force, by-ID and terminal comparisons
passed on all-Go and with Rust History, including the backoff and event-six cases.
Clippy and the History tests passed. Its formatting step failed only on
`nexus_cancel.rs`, which is the same on main; the workflow now checks the format of
`temporal-history` alone.
