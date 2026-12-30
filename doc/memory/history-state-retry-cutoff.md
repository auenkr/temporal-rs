# Run timeout before the execution deadline

Dispatch `history-state-backfill.yml` with `retry_cutoff=true`.
The Go source leaves tasks unpolled. Each run times out after two
seconds with retry delays of four, eight and ten seconds (capped).
Execution deadlines of five, thirteen and twenty-four seconds leave
one attempt available, but the next delay would overshoot the deadline.
The continued case counts attempts from the continuation, excluding
the root that issued the command.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/workflow/retry.go` checks maximum attempts first,
caps the interval, then uses a strict After comparison. Equality permits
a retry. The timer executor closes with TIMEOUT and an empty new run ID
when retry backoff would cross the deadline. The close can therefore
precede execution expiration even when another attempt is allowed.

Rust uses the recorded close time instead of the receiver clock and
computes the interval with the workflow retry helper before comparing
the deadline. A positive capped delay is required. The start and
snapshot must agree on policy fields, attempt and deadline. The run
deadline must have passed, the execution deadline must still be ahead,
and the timeout must have no successor. This case excludes cron,
non-retryable type lists, worker-requested retry delays and task starts.

[Run 52801144534](https://github.com/auenkr/temporal-rs/actions/runs/52801144534)
on c7cc80689 passed formatting, ten Rust tests and all four paired jobs.
The Rust boundary test accepts a one-nanosecond overshoot and rejects
equality, an already expired execution and exhausted attempts. Each
receiver covered nine root/retry and eight continuation cases, fetching
45 chain histories once each. Both two-run and all six three-run orders
preserved the terminal owner, shared deadline, close times, attempts,
links, branch identity and decoded SQL events through duplicate replay.
Stale snapshots returned Aborted without refetch or checked row changes.
