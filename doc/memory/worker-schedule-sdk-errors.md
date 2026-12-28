# System Worker schedule activity failures

Pick `f71130700dec74e852961d9ec6001aafbd50388f` on Worker base
`b11f702fdb7b13d6c0fc5026501e63dc62bc3b9d`. The SDK activity path previously
used the gRPC code name and a short retry allowlist. This collapsed a typed
duplicate workflow start and a generic conflict into AlreadyExists. The
scheduler workflow recognizes `serviceerror.WorkflowExecutionAlreadyStarted`
as a user schedule error and excludes it from the schedule action error metric.

The SDK now decodes status details through temporal-common ServiceError and
uses the same transient plus deadline rule as the native scheduler. Local
blocked and malformed watch errors use the plain error representation.
Typed duplicate start is permanent, generic AlreadyExists retryable. Likewise
NamespaceNotActive is permanent and generic FailedPrecondition retryable.
The rate-limited delay response and watch not-found handling remain separate.

[Actions 52219554522](https://github.com/auenkr/temporal-rs/actions/runs/52219554522)
passed on attempt 1, job `161482001942`, artifact `18019842641` (schedule-errors).
A Go test overlay called the pinned scheduler's translateError at
`6f1263af4e13f70502187053004d4680d582e043`. Rust consumed the serialized
statuses and matched all 48 message, type and non-retryable tuples across
four operation labels and twelve error cases. Both Rust tests and formatting
passed. This tests the translation boundary with real Go wire details. It
does not exercise a live poller, SDK failure serialization, metrics emission
or actual retry timing. The original mismatch was identified by source review.

## M7 wiring

No new registrations or queues. With feature sdk, existing VersionActivities
methods for StartWorkflow, WatchWorkflow, CancelWorkflow and TerminateWorkflow
delegate to sdk/schedule.rs. Preserve status details through the clients.
The native components.rs registry uses scheduler::register_activities and
already translates typed failures independently. Keep the isolated queue
guard on drainage_worker. Migration remains on its existing path. No History,
startup, lifecycle or shared registration edits. The focused workflow runs on
the isolated branch and also declares manual dispatch.
