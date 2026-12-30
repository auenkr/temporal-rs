# Client cancellation during snapshot backfill

Dispatch `history-state-backfill.yml` with `cancellation=true` to
compare worker-command cancellation with a client request followed
by the same worker command. Both cases cover standalone roots and
all two-run and three-run Continue-As-New orders.

At Go pin `6f1263af4e13f70502187053004d4680d582e043`,
`service/history/api/requestcancelworkflow/api.go` checks the first
run ID and treats repeated cancellation requests as successful.
`service/history/workflow/mutable_state_impl.go` sets CancelRequested
when applying the event. The client request ID is active-side metadata
and does not appear in the history event.

Wait until task 2 is scheduled to avoid racing continuation backoff.
Send the same request twice with the first run ID. Exactly one request
at event 3 carries the reason and identity. Task start 4 and completion
5 still reference schedule 2. Close 6 references completion 5 and
retains the worker payload. The command-only control closes at 5.

The new paths require attempt one without cron, retry policy, fork or
successor. The client request cannot identify an initiating workflow.
Requests during a started task and buffered events remain outside this
case. Existing predecessor and current-owner checks apply.

[Actions run 52836577310](https://github.com/auenkr/temporal-rs/actions/runs/52836577310)
on `7cd6df142` passed formatting, 19 Rust tests and all four paired
jobs. Each receiver verified 18 orders and 46 run histories. Duplicate
snapshots preserved the cancellation flag and branches without another
fetch. Stale replay returned Aborted with storage and ownership intact.
