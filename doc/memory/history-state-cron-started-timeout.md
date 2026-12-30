# Cron run timeout with a started workflow task

At Go pin `6f1263af4e13f70502187053004d4680d582e043`,
`TimeoutWorkflow` in `service/history/workflow/util.go` force-closes
an outstanding workflow task before adding the run timeout. The
active timer executor still chooses retry before cron. The next run
inherits the workflow timeout failure and any prior completion result.

Dispatch `history-state-backfill.yml` with `cron_started=true`. Poll
the Go task and hold its token. Giving the task the same two-second
timeout as the run lets the earlier run timer fire first. The fixture
checks the source history so a task timeout or unpolled task cannot
silently substitute for a forced close.

Rust permits a five-event timeout only on a linked cron snapshot.
Event 3 starts the task scheduled at 2. The final batch must contain
the force-close failure referencing 2 and 3, then the timeout at 5.
The existing timeout validator checks the retry state and successor
ID. Cron policy, ancestry and ownership checks still apply. This
does not extend terminal timeouts, transient tasks or buffered events.

The three cases cover consecutive timeouts, a prior successful result,
and a retry followed by exhaustion and a cron reset. The receiver
checks duplicate deliveries, stale predecessor rejection, persisted
branches, full history and current ownership in each delivery order.

[Actions run 52824957285](https://github.com/auenkr/temporal-rs/actions/runs/52824957285)
on `9d08fa4c7` passed formatting, 17 Rust tests and six paired jobs.
Each receiver verified 20 delivery orders covering 58 run histories.
All 20 stale predecessor checks per receiver retained the current run.
