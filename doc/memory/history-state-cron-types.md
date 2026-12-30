# Non-retryable type lists with finite cron retries

Dispatch `history-state-backfill.yml` with `cron_types=true`.
The Go source uses a two-attempt policy and @every 3s. Each chain
ends in worker cancellation. Native delivery stays blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043 the workflow
retry decision in `service/history/workflow/retry.go` calls
`common/retrypolicy.IsRetryableFailure` before checking attempt limits.
On a match the close retains NON_RETRYABLE_FAILURE and links to the
next cron run. Retry stops for this occurrence. Cron restarts at
attempt one with the same policy and the previous failure.

The matching fixtures include CronFailure and TemporalTimeout:StartToClose.
In the three-run application case an unlisted Transient failure retries
once, then CronFailure takes precedence over exhaustion. Two matching
timeouts in a row each go directly to cron. Controls use cronfailure,
TemporalTimeout:Heartbeat and TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE.
These permit the original retry and then exhaustion.

Rust checks the persisted list against the start policy and uses the
workflow retry matcher for failures and start-to-close timer decisions.
Linked non-retryable closes have a distinct validation path from terminal
timeouts. Unlimited combined retries, unverified ancestry gaps and
run timeout after task start remain outside this change.

[Run 52820961984](https://github.com/auenkr/temporal-rs/actions/runs/52820961984)
on 10020e93b passed formatting, fifteen Rust tests and all eight paired
jobs. Each receiver covered 28 cases and fetched 80 chain histories once
apiece. The matching cases passed both two-run orders and all six
three-run orders. Both controls passed all six three-run orders.
Only the canceled run became current. Duplicates and replay after stale
rejection preserved the policy lists, schedule, attempts, failure data,
deadlines, branches and decoded SQL events. Stale predecessors returned
Aborted without refetch or checked SQL row changes.
