# Reverse BUFFER_ALL: worker-canceled blocker

Base `a548d76a5` includes the failed-blocker support. Eval `8ac6355b` adds
a third independent schedule after the success and failure controls. The
worker issues CancelWorkflowExecution with two payloads including its run ID.
This tests a worker close command, not an external request-cancel RPC.

Pinned Go `service/history/workflow/mutable_state_impl.go:1005` constructs
`operation canceled` with CanceledFailureInfo containing the close details.
`chasm/lib/scheduler/completion.go:42` restores Canceled rather than Failed.
The Rust candidate changes only the internal scheduler close guard and
workflow completion mapping. No external callback or update expansion.

Require matching history details, exact retained failure before and after
drain, full invoker status and close time, callback success on attempt one,
and SQL target counts 0 → 1 → 1 across handback → 2 in enqueue order.
Keep the closed source and V1 owner stable. Go control restarts Go; mixed
changes only History Go → Rust → Go. Baseline `52138847462` at `f417755c2`
queued; candidate separate, no runtime results claimed yet.
