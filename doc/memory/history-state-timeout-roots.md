# Timeout roots in snapshot backfill

Dispatch `history-state-backfill.yml` with `timeout_roots=true`. The
timeout-root comparison starts Go workflows with a four-second run
timeout inside a two-minute execution deadline. The first task is never
polled. One workflow has no policy. Others have a finite retry limit of
two or three and one-second initial backoff. Both receivers also run
the previous timeout-exhausted and timeout-orders cases on the same SHA.

At Go pin 6f1263af4e13f70502187053004d4680d582e043 the run timer in
`service/history/timer_queue_active_task_executor.go` asks for retry
backoff before the execution deadline. Without a policy the close has
RETRY_POLICY_NOT_SET. A retrying root instead closes with IN_PROGRESS
and the next run ID. The first retry starts at attempt two and points
directly to the first execution. A finite exhausted retry closes with
MAXIMUM_ATTEMPTS_REACHED. No workflow-initiated continuation precedes
the timeout root.

Rust checks attempt one, no previous run, failure, cron schedule or
continuation initiator, and matching retry policy presence and limit.
Linked roots retain the close clock and newer-owner checks. They also
check the known retry ancestry, including the single missing intermediate
case when the exhausted retry arrives first. Only the terminal run can
become current. Scope remains a scheduled but unstarted task, a
three-event timeout history, one version and no transition history.
Execution deadline expiration and cron are outside this change.

[Run 52795994566](https://github.com/auenkr/temporal-rs/actions/runs/52795994566)
on 6c9c9aa89 passed formatting, eight Rust tests and all six paired jobs.
Each receiver fetched 23 timeout-root histories once across the standalone
case, both two-run orders and all six three-run orders. Duplicate delivery,
stale predecessor rejection (the root itself for the singleton) and full
replay preserved ownership, branch identity, links, attempts and decoded
SQL history. All six three-run and 24 four-run Continue-As-New timeout
orders passed again on the same source.
