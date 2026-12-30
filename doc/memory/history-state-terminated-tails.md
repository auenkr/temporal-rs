# Termination of roots and Continue-As-New tails

At Go pin `6f1263af4e13f70502187053004d4680d582e043`,
`TerminateWorkflow` in `service/history/workflow/util.go` fails any
started workflow task with FORCE_CLOSE_COMMAND before appending the
termination event. The close carries the supplied reason, details and
identity. With only a scheduled task, Go skips that failure.

Dispatch `history-state-backfill.yml` with `termination=true`. The
three cases terminate during backoff, after scheduling or with the task token held.
The reason identifies the terminal run. Check the Go identity and
payload, then compare complete histories and persisted branches on
each receiver. Use both two-run orders and every three-run order,
plus standalone roots for scheduled and started tasks. Only the
terminal run may become current.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52833616524)
showed a positive first-task backoff on a rapid Go continuation.
Immediate termination produced event 2 before scheduling. Use an
explicit 30-second backoff on the final continuation to isolate this
case. Wait for schedule 2 in the unpolled case. Rust accepts a
two-event termination only after a delayed workflow-initiated start.

Rust shares the force-close checks with run timeouts. Schedule 2 and
start 3 must match the failure in the final batch. The snapshot status
determines the required close event. Termination requires no successor.
The new shapes require attempt one and exclude cron, retry policies,
forks and transition histories. Continued tails use the existing
workflow initiator, predecessor link and first-run checks.

[Actions run 52835047379](https://github.com/auenkr/temporal-rs/actions/runs/52835047379)
on `9adacd066` passed formatting, 18 Rust tests and all six comparison
jobs. Each receiver verified 26 delivery orders and 68 run histories.
Duplicates preserved branches without refetching. All stale replays
returned Aborted with unchanged storage and current ownership.
