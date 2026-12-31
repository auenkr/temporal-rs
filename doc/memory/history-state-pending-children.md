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

Already-started children, abandon policy, multiple children, cross-namespace
targets, nested or linked parents, cron, workflow retries and mixed pending
operations remain outside this recovery path.
