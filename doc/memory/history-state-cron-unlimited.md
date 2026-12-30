# Unlimited cron retry snapshot recovery

Dispatch `history-state-backfill.yml` with `cron_unlimited=true`.
The source uses @every 3s, a one-minute execution deadline, one-second
initial retry delay and two-second cap. Every fixture explicitly cancels
the last run by worker command. No fixture waits for retry exhaustion.
Native delivery stays blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043 the attempt check in
`service/history/workflow/retry.go` applies only to positive limits.
An absent policy yields RETRY_POLICY_NOT_SET. A policy with zero maximum
attempts continues retryable failures and run timeouts while the deadline
allows. Retries retain the schedule and increment the attempt. A success
or listed failure resumes cron at attempt one.

The failure and timeout fixtures cancel a retry at attempt two, three
or four. The four-run order delivers the canceled retry first, with
one intervening retry missing. Recovery checks both adjacent IDs, policy,
clock ordering and the expected attempt without wrapping the counter.
Success and listed-failure fixtures retry once, then resume cron and
cancel that scheduled run. A zero limit cannot authorize a linked
MAXIMUM_ATTEMPTS_REACHED close. Negative limits, unproven gaps and
timeout after task start stay guarded.

[Run 52822712372](https://github.com/auenkr/temporal-rs/actions/runs/52822712372)
on 714f6f1a0 passed formatting, sixteen Rust tests and all eight paired jobs.
Each receiver passed nine orders each for failures and timeouts and six
each for success and listed failure. The 30 cases fetched 88 chain
histories once per receiver. Only the canceled run became current.
Duplicates and replay after stale rejection preserved retry policy,
attempts, schedule, links, deadlines, failures, results, branches and
decoded SQL events. Stale delivery returned Aborted without refetch
or changes to checked SQL rows.
