# Cancellation progress on the shared parent

Base b9de5c6df, pinned Go 6f1263af4e13f70502187053004d4680d582e043.
The [earlier child coordinator](https://github.com/auenkr/temporal-rs/blob/04a6dd4f4/doc/memory/worker-batch-child-coordinator.md)
had no pending parent activity. Both Frontends returned 0/0 while running
and after stop, even when the first target had recorded the child request.

Pinned Go service/frontend/workflow_handler.go (DescribeBatchOperation)
and Rust temporal-frontend/src/workflow_handler/batch/jobs.rs read the
completed memo only on completion. Otherwise both read the first pending
activity heartbeat. Go History includes pending activities in closed
execution descriptions. A child heartbeat alone cannot populate the parent.

Select only child_progress in worker-query-ledger.yml. The isolated Go SDK
coordinator waits for the child run ID and starts one reporting activity.
It matches each target run's cancellation origin to the child run and its
initiation event before counting it once. The activity heartbeats the
pinned batcher's HeartBeatDetails. Both workflows wait for independent
verification on completion, when the parent publishes normal memo stats.
The probe waits for a persisted heartbeat before checking public Describe
and releasing or stopping the child.

This tests two explicit targets with the stock Worker stopped, Go History
and Matching, and a dedicated SDK child queue. Polling whole histories
every 250 ms is an eval technique. Stop before heartbeat persistence,
stop between reporter completion and memo publication, competing pollers,
replay compatibility and query restart undercounts remain outside coverage.
