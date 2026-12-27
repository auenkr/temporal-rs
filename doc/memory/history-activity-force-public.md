# Public completion before a worker poll

Prepared on `bd59e5dc556ce360bf84d74a6e7214572a56cff8` while direct run
`52060835130` was queued. No Rust changes. The public workflow is reusable
only, with no push or manual trigger. Do not invoke it before reviewing the
direct baseline and candidate. Use it in an approved Actions caller later,
on a SHA including the direct fixture and any confirmed fixes.

## Route audit

`go/service/frontend/workflow_handler.go` (`RespondActivityTaskCompletedById`)
checks a nil request, resolves the namespace, requires an activity ID, then
checks identity byte length. An empty workflow ID may choose standalone
activity handling; it is not a missing-workflow test for this route. The
probe supplies a workflow ID and never creates a component reference.

For a workflow activity, Frontend serializes the same by-ID token as the
direct fixture: namespace ID, workflow ID, optional run ID, empty scheduled
event ID, activity ID, empty type, attempt one, no clock, empty versions,
no component reference and stamp zero. Frontend sends namespace ID on the
History wrapper but **does not** populate the inner completion's Namespace
field. The direct probe sets it. Go uses the wrapper and token for routing
and lookup, not that inner field. The public probe tests the real envelope.
`go/client/history/client_gen.go` routes by namespace ID and token workflow
ID. History checks the active namespace, resolves an omitted run to current,
acquires the run lease and checks running state before looking up the ID.

The matrix leaves `limit.maxIDLength` (1000) and `limit.blobSize.error`
(2 MiB) at their defaults. Oversized serialized results are replaced by a
non-retryable server failure and sent to `RespondActivityTaskFailed` instead.
An unstarted activity cannot accept that failure: expect typed task NotFound,
not a forced success or persisted failure. This control checks the observable
outcome, not a trace of which RPC was sent. A transport size rejection is a
fixture failure, not evidence about the History lookup.

## Persistence and paired checks

Only by-ID completion bypasses the started check; ordinary scheduled tokens,
heartbeat, failure and cancellation must still reject unstarted work. Go's
`respondactivitytaskcompleted/api.go` fabricates a start with empty request
ID and the supplied identity, re-reads the activity and completes it in the
same update. `mutable_state_impl.go` validates the start reference, emits a
transient start when required and deletes the pending activity. The update
helper adds a workflow task only when none is pending and the workflow is
not paused. The fixture is running, unpaused and has no pending workflow task.

`history_activity_force_public` uses raw WorkflowService gRPC for every
completion; direct History is read-only. It tests omitted and explicit run
IDs on separate unpolled workflows before replacing History. It compares
the persisted activity before and after rejected requests, then requires
both run-ID forms of replay to reject a replacement payload, including after
Go takeover. The shared direct assertion checks the original payload, linked
start and completion, one follow-up workflow task and no pending activity.
No cross-run reuse, concurrent poll race, durable crash or standalone claim.
