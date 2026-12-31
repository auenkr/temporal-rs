# Pending child at parent completion

Dispatch `history-state-backfill.yml` with `cancellation=child-pending`.
The root parent completes its first task at 4, initiates one same-namespace
child at 5, and completes at 6 in the same batch. Both terminate and
request-cancel parent-close policies retain the initiation without a child
start event, child run ID or clock.

At Go pin `6f1263af4e13f70502187053004d4680d582e043`,
`generateChildWorkflowRequestID` derives `parentRunID:5:version`.
Compare the entire reconstructed ChildExecutionInfo before replacing it
with snapshot data. Unlike activity and timer refresh, Go's
`refreshTasksForChildWorkflow` generates a start transfer for the new
pending row even on a closed parent. One transfer is correct; it is not
evidence of a started child. Equal-version replay must not generate another.

[Focused run 52909982149](https://github.com/auenkr/temporal-rs/actions/runs/52909982149)
at `f7d0105d6` passed 26 Rust tests and eight Go/Rust comparisons. Two
deliveries preserved parent ownership, history, branch and the full child
row with one remote fetch. PostgreSQL insert auditing saw one correctly
targeted transfer total. Neither cluster had a child execution. Rust rejected
altered request IDs, targets, batch IDs, counts and invented started run IDs
before publication, and a changed request ID on replay.

## ABANDON before a child starts

Dispatch `history-state-backfill.yml` with `cancellation=child-abandon`.
Pinned Go explicitly skips case 3 in
`service/history/transfer_queue_active_task_executor.go:938`: the parent
is closed, the child has not started, and the policy is ABANDON. A closed
parent cannot record a start event, so retries cannot safely distinguish
a completed child from reuse of its workflow ID. ABANDON can preserve an
already-started child; it does not authorize a new start in this case.

[Focused run 52910902708](https://github.com/auenkr/temporal-rs/actions/runs/52910902708)
at `f749bd517` passed 26 Rust tests and all four Go/Rust pairings. Two
deliveries produced one standby transfer total and zero child executions
on either cluster. Rust rejected substituting TERMINATE both before the
parent was published and on duplicate replay. Parent ownership, history
and the full child row remained unchanged.

## ABANDON after the child starts

Dispatch `history-state-backfill.yml` with `cancellation=child-started`.
The parent initiates at 5, records ChildWorkflowExecutionStarted at 6 and
schedules another workflow task at 7. That task starts at 8 and completes
at 9; parent completion is 10. Pinned Go permits rescheduling the first
task of an already-started abandoned child, not creating a new execution.
The child retains its own run ID and its original parent initiation link.

The direct fixture removes the child shard clock from the database row
before sending, as Go's SanitizeMutableState does for replication. Rust
requires a clock-free row, validates namespace, type, workflow and run IDs
against event 6, and compares the rebuilt row before publication.

[Focused run 52912042330](https://github.com/auenkr/temporal-rs/actions/runs/52912042330)
at `2020e0d4c` passed 26 Rust tests and all four Go/Rust pairings. Duplicate
parent delivery retained the original active child and its exact two-event
history (start and first task schedule). One parent history fetch and one
standby start transfer occurred in total, with no standby child. Rust
rejected changed child identity and policy. Parent ownership stayed intact.

## TERMINATE and REQUEST_CANCEL after the child starts

Dispatch `history-state-backfill.yml` with `cancellation=child-effects`.
Wait for the child's first task to be scheduled before completing the
parent at event 10. Go's `applyParentClosePolicy` targets the first run ID
and checks the parent relationship. In both cases the closed parent still
retains its child row. Inspect the child's own history for the effect:

- TERMINATE: event 3 terminates the child with reason `by parent close policy`
  and identity `history-service`. Its current run stays terminated.
- REQUEST_CANCEL: event 3 requests cancellation from the exact parent run,
  with external initiated event ID zero and identity `history-service`.
  The child stays running until a worker acts on the request.

[Focused run 52912942216](https://github.com/auenkr/temporal-rs/actions/runs/52912942216)
at `7e505c582` passed 26 Rust tests and eight Go/Rust comparisons. Duplicate
parent replay preserved both owners, ancestry, the child row and the exact
three-event child history. Each case fetched once and recorded one standby
start transfer total without creating a standby child. Rust rejected policy
substitution before publication and on replay.

## External parent termination before second task pickup

Dispatch `history-state-backfill.yml` with `cancellation=child-external`.
Wait for the child's first task schedule but do not poll the parent's
second task. The parent records initiation 5, child start 6, schedule 7
and external termination 8 in a separate final batch. Validate the start
link before accepting termination. A second task already started requires
the different force-close sequence below.

[Focused run 52914014873](https://github.com/auenkr/temporal-rs/actions/runs/52914014873)
at `c9598600d` passed 26 Rust tests and all 12 Go/Rust comparisons.
ABANDON retained the running child's two events. REQUEST_CANCEL added
one parent-attributed request and left the child running. TERMINATE
added one policy termination and closed the child. Duplicate replay
preserved both owners, ancestry, exact histories and the child row with
one parent fetch and one standby transfer total. No standby child started.

## External termination with the second parent task in flight

Dispatch `history-state-backfill.yml` with `cancellation=child-inflight`.
The parent polls schedule 7 and records task start 8. External termination
writes task failure 9 (FORCE_CLOSE_COMMAND, schedule 7, start 8) and
termination 10 in one batch. Validate those links rather than accepting
the first task's IDs 2 and 3 or a normal task completion at 9. Submitting
the held token after termination returns NotFound without changing history.

[Focused run 52914987700](https://github.com/auenkr/temporal-rs/actions/runs/52914987700)
at `c1176553f` passed 27 Rust tests and 12 paired comparisons. All rejected
the stale completion. ABANDON left the child running unchanged, REQUEST_CANCEL
added one request, and TERMINATE closed it once. Duplicate delivery retained
parent and child ownership, ancestry and exact histories with one fetch,
one standby transfer and no standby child.

Multiple children, cross-namespace
targets, nested or linked parents, cron, workflow retries and mixed pending
operations remain outside this recovery path.
