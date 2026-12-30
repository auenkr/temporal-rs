# Cron snapshot recovery with a retry policy

Dispatch `history-state-backfill.yml` with `cron_retry=true`.
The Go source uses @every 3s and a two-attempt policy with one-second
initial backoff. Three cases cover successful completion, worker
application failure and an unpolled task reaching run timeout. The
worker cancels the final run. Native delivery stays blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043, both the command
failure handler and the active run timer evaluate retry before cron.
The first failure or timeout closes with IN_PROGRESS. Its retry starts
at attempt two with the retry initiator. When that run fails or times
out, MAXIMUM_ATTEMPTS_REACHED still has a successor ID. The next start
uses the cron initiator and resets to attempt one. A successful close
goes directly to cron. SetupNewWorkflowForRetryOrCron in
`service/history/workflow/retry.go` retains the policy and schedule.

Rust accepts these linked closes for two-attempt policies with no
non-retryable type list. It checks the start policy against snapshot
fields and distinguishes linked exhaustion from terminal exhaustion.
Adjacent failure and timeout checks compare the policy, schedule,
initiator, continued failure and last result. Worker closes still
require five events. Run timeouts require three events with an
unstarted task. Other policy limits and timeout after task start
remain outside this combined path.

[Run 52814398436](https://github.com/auenkr/temporal-rs/actions/runs/52814398436)
on d5408f322 passed formatting, thirteen Rust tests and six paired jobs.
Each receiver passed eight completion orders, six application failure
orders and six timeout orders, fetching 58 chain histories once each.
Only the canceled run became current. Duplicates and full replay retained
the retry policy, schedule, attempts, links, failure details, completion
results, branches and decoded SQL events. Stale predecessor snapshots
returned Aborted without refetch or checked SQL row changes.
