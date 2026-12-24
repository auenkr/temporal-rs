# History activity slot release

Go's recordactivitytaskstarted sets ActivityInfo.Limiters immediately before
the start event. Rust now uses update_activity for that write on the first
delivery. A duplicate start returns the original result without changing the
slots. Removing a reference, clearing a started attempt or closing a workflow
with held slots can enqueue ReleaseLimiter. The active transfer issues one
routed Batch per concurrency slot. A repeated release is idempotent.

## Dispatch against both implementations

The limiter_dispatch scenario uses the helpers from M1's concurrency_slots.
It starts a workflow on a private task queue and schedules an activity without
a worker polling it. Reserve and commit a single slot with the activity event
as owner. Verify that the limiter has no room. Send RecordActivityTaskStarted
twice with the same request ID, then terminate the workflow through Frontend.
The scenario only probes the slot after termination. It never releases it
directly. This tests storage, generation of the transfer, dispatch and the
owner's Batch handler. It bypasses Matching's slot reservation policy.

Run 51605171928 passed all eight combinations at b312d92e with Matching
96d0d3cd and the M1 server at 8400df35. The earlier 51604221745 did not
build because 77fa5eb7 needed the lockfile update included in 8400df35.

## Errors, retries and redrive

The pre-server branch wip/m2-activity-limiters has the limiter_redrive
scenario. It intentionally needs a Rust History build without ConcurrencyService.
51602972483 passed all eight combinations at 6d63c573. For Rust History, Go
reserved the slot first. Rust then stored the references, closed the workflow
and got Unimplemented on release. The test waited until a single transfer
was in the DLQ and the original slot was absent from transfer_tasks. Go then
verified that the slot was still occupied, checked the DLQ task type, merged
it, and verified that capacity was restored. With Go History the same scenario
expects normal dispatch. The redrive variant is not a success test for a host
that can serve the RPC.

The Rust shard test activity_slots_survive_duplicate_start_and_release_retry
also changes the duplicate's slot ID and simulates an unavailable reply to
the first Batch. It verifies a retryable error and identical release requests
on redelivery. This fault is injected at the dispatcher boundary, not on
the live gRPC connection.

The combined preview includes M6 command validation and M1's full-precision
timer check. The activity command in a shard test must specify the task queue,
as it does in the live comparison. In 51609749399 that test alone failed
validation before scheduling an activity. Live dispatch 51609515962 passed
with the stricter validator and both implementations.
