# Failed cron snapshot continuations

Dispatch `history-state-backfill.yml` with `cron_failure=true`.
The Go source uses @every 3s with no retry policy. In cron-failure,
each predecessor fails with its own run ID in application failure
details. In cron-mixed, a successful root precedes a failed middle
run. The worker cancels the last run in both cases. Native delivery
stays blocked.

At pin 6f1263af4e13f70502187053004d4680d582e043, the failure handler
in `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go`
checks retry before cron. The linked failed close retains
RETRY_POLICY_NOT_SET. The next cron start has attempt one and positive
backoff. handleCron passes on the failure and preserves the previous
start's last successful result when failure is present.

Rust distinguishes this linked close from an IN_PROGRESS retry.
It requires a failure, a matching completion ID and successor, and
the no-policy cron shape. An available failed predecessor supplies
the stored failure and previous result for comparison. A late middle
run checks those fields against its current child. The scope remains
five-event runs without a retry policy. Timeout-driven cron and
combined cron and retry policies remain outside this change.

[Run 52809324197](https://github.com/auenkr/temporal-rs/actions/runs/52809324197)
on 875d03fae passed formatting, eleven Rust tests and all four paired
jobs. Each receiver covered both two-run failure orders and all six
three-run orders for each scenario, fetching 40 chain histories once
each. Only the canceled run became current. Duplicates and replay after
stale predecessor rejection preserved failure details, prior results,
schedule, links, attempts, branches and decoded SQL events. Stale
delivery returned Aborted without refetch or checked SQL row changes.
