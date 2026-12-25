# Worker parent-close processor

The dedicated Go queue is `temporal-sys-processor-parent-close-policy`. The workflow
receives `ParentClosePolicyProcessorChannelName` signals, schedules one activity per
batch, then checks for another buffered signal. It closes when that buffer is empty.
The Go server passes a JSON struct to the default SDK converter. Its outer keys include
`ParentExecution` and `Executions`, the embedded protobuf uses `workflow_id` and
`run_id`, and each detail uses `WorkflowID`, `NamespaceID` and `RunID`.

The Rust implementation in `rust/crates/temporal-worker/src/parent_close.rs` registers
the workflow and activity separately on the system workflow compatibility runtime.
The activity passes the parent to History, targets the current run by workflow ID, and
checks the child's first execution run ID. Child-only enforcement requires both parent
IDs. Legacy requests omit the parent. Missing children and namespaces are ignored,
and other local errors retry with a 10 second initial interval, factor 1.7 and five
minute cap. The workflow consumes the next signal after a terminal activity failure,
as in Go. The system high-priority background caller takes the target namespace name.

## Live comparison

Run Worker compatibility on Actions. The overlay in `evals/worker/testdata` injects
a live History connection into Go's original ProcessorActivity. Use the internode
dialer so gRPC status details become Go service errors. With a raw connection a
missing child can incorrectly trigger a retry instead of allowing the batch to proceed.

TestParentCloseHandoff starts real children with the parent's automatic policy set
to abandon. This isolates the processor from inline History enforcement. Signal with
start sends a missing child, terminate, request-cancel and abandon. Only the first
workflow poller runs until ActivityTaskScheduled. It stops, the test sends a legacy
request for an independent workflow, and a worker of the other implementation takes
over workflow and activity polling. The test checks worker identities, timeouts,
activity completion counts, cancellation and termination metadata, and completion
of the abandoned child after an explicit signal. Both directions use a Go cluster.

## Scope

The Rust example accepts only an eval namespace and isolated queue. Its Frontend
polling is internal worker transport and its History calls are private server RPCs.
The Go SDK supplies the application and controller. No Rust application client or
endpoint changed. Production global polling and shared queue eligibility remain
guarded. History threshold routing, global worker startup, and forwarding requests
to a different active cluster on NamespaceNotActive remain open. The local activity
currently returns that error for retry.

The [Worker compatibility handoff step](https://github.com/auenkr/temporal-rs/actions/runs/51706688895)
passed both directions on `3c530677` with two scheduled and completed activities per run.
