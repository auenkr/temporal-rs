# Non-retryable error types in timeout snapshot recovery

Use `timeout_types=true` on `history-state-backfill.yml`. The Go source
leaves the timeout task scheduled but unstarted. Native history delivery
is blocked. The eval checks the source start policy and close reason,
then compares the receiver's persisted list with the source after replay.

At pin 6f1263af4e13f70502187053004d4680d582e043,
`common/retrypolicy/retry_policy.go` matches the exact string
`TemporalTimeout:StartToClose`. In `service/history/workflow/retry.go`
this check precedes both maximum attempts and backoff. The active run
timer uses a start-to-close timeout failure. An already expired execution
skips this policy decision.

[Initial run 52803486992](https://github.com/auenkr/temporal-rs/actions/runs/52803486992)
stopped at source policy validation. The suffix `startToClose` is
invalid. Use the protobuf name `TIMEOUT_TYPE_START_TO_CLOSE` to test
the distinction between enum parsing and literal retry matching.

The listed case includes the exact entry after a heartbeat timeout,
the protobuf spelling and an application type. It checks a single-attempt root
and workflow-initiated continuations with another attempt available.
The control omits the exact entry. Its root and later attempts retry
until the capped delay would exceed the still-future execution deadline.

Rust shares the exact matcher with workflow retry decisions. Recovery
requires agreement between snapshot and history lists, and between
adjacent timeout retries. A listed run timeout must have no successor.
The snapshot path still excludes cron, started tasks and arbitrary
application failure histories from this timeout handling.

[Run 52805382476](https://github.com/auenkr/temporal-rs/actions/runs/52805382476)
on e5ef3386c passed formatting, ten focused Rust tests and all four
paired jobs. Go accepted the protobuf spelling and still retried.
Only the exact StartToClose entry produced NON_RETRYABLE_FAILURE,
including at maximum attempts one. Each receiver covered 18 cases
and fetched 46 chain histories once each. Duplicate and stale replay
preserved the terminal owner, type lists, attempts, deadlines, links,
branches and decoded SQL history. Stale delivery returned Aborted
without refetch or changes to checked rows.
