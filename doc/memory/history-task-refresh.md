# Direct History task refresh and first-task verification

Pinned Go 6f1263af. Existing Admin scenarios check forwarding. The paired
`history_task_refresh` probe instead calls both History RPCs on 7234, with
only Go peers. `History task refresh and verification` uses the shared early
compile step and retains `history-task-refresh` traces and manifests.

The Go Refresh handler routes by the outer namespace and nested execution,
then refreshworkflow.Invoke validates the UUID. An empty namespace with a
valid execution yields `Missing namespace UUID.` rather than Verify's earlier
`Namespace not set on request.` Rust now lets Refresh reach its engine check.
The probe also checks malformed UUID, unknown run, missing Verify execution,
stale minimum namespace config version and typed delayed WorkflowNotReady.
Closed runs without a first task verify successfully. Resend is disabled.

An insert trigger on the disposable database captures transfer payloads before
queue cleanup. On an unpolled task, initial scheduling and four refreshes
(explicit/current on each side of Go takeover) must yield five distinct task
IDs for schedule 2. Verify and rejected calls must not increment the execution
version. Successful refresh writes passively without advancing history. Go
then completes the task, and another closed refresh must not create another
workflow task. Require exactly one linked five-event execution. This checks
durable effects, not that Matching received only one transfer request.

Stacked on acfe6c0d. Coordinator confirmed shard run 52059125947 passed at
c3572bfa. This new combined scenario awaits its own Actions result.
