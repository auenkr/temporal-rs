# Client cancellation during snapshot backfill

Dispatch `history-state-backfill.yml` with `cancellation=true` to
compare worker-command cancellation with client requests before and
during the first workflow task. All cases cover standalone roots and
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
Existing predecessor and current-owner checks apply.

[Actions run 52836577310](https://github.com/auenkr/temporal-rs/actions/runs/52836577310)
on `7cd6df142` passed formatting, 19 Rust tests and all four paired
jobs. Each receiver verified 18 orders and 46 run histories. Duplicate
snapshots preserved the cancellation flag and branches without another
fetch. Stale replay returned Aborted with storage and ownership intact.

## Cancellation during task execution

The `started-requested-canceled-tail` case holds the token for task
start 3 while sending the same request twice. Go buffers the request.
Complete this task without commands. As described by the scheduling
logic in `service/history/api/respondworkflowtaskcompleted/api.go`,
buffered events cause a follow-up workflow task.

The final history contains completion 4, one client request at 5 and
schedule 6 in the same batch. The worker starts at 7 and completes at
8 with the cancel command. Close 9 must reference completion 8.
Rust validates the flushed batch and both task links. Snapshots with
unflushed events or retry ancestry remain
outside this path. Use the existing `cancellation` dispatch input as
this workflow has reached GitHub's 25-input limit.

[Actions run 52838077244](https://github.com/auenkr/temporal-rs/actions/runs/52838077244)
on `885a20114` passed formatting, 20 Rust tests and all six paired
jobs. Each receiver checked 27 orders and 69 run histories. Duplicate
requests yielded one event. Duplicate snapshots preserved branches
and the request flag without refetching. Every stale replay returned
Aborted without changing storage or current ownership.

## External workflow requests

The same `cancellation=true` input includes `external-canceled-tail`
and `started-external-canceled-tail`. Use a separate Go workflow in
the same namespace to issue RequestCancelExternalWorkflowExecution
against the exact target run. Wait for the sender's acknowledgement
before completing a held target task. Check that initiation 5 and the
acknowledgement name the same target. Only the target chain is sent
through snapshot recovery.

At the same pin, `service/history/transfer_queue_active_task_executor.go`
passes the sender workflow and run, initiating event ID, reason and
`history-service` identity to History. The cancellation request records
this origin at event 3 or 5 depending on whether the task has started.
The sender is independent of the target's first run and predecessor.
The receiver checks origin fields against the target identifiers without
requiring the sender to be replicated first. It does not verify the
sender's history remotely. Parent-close requests without an initiation
ID and snapshots containing unflushed events remain excluded.

[Actions run 52839527393](https://github.com/auenkr/temporal-rs/actions/runs/52839527393)
on `d3bad11e8` passed formatting, 21 Rust tests and ten paired jobs.
Each receiver checked 45 delivery orders and 115 run histories, including
18 orders and 46 histories with external requests. Duplicate delivery
preserved the cancellation flag, full history and branch without another
fetch. Stale replay returned Aborted with storage and ownership intact.
