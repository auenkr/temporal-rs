# Workflow-task retry with a replacement worker

Prepared on deacedc6, no dispatch. `history_heartbeat_capability` checks same-start
replay and inline inheritance. Matching recovery changes the task but retains the
worker queue. Neither proves routing after a failed or timed-out attempt.
Pinned Go `tests/workflow_heartbeat_notification_test.go` covers transient and
timeout retry tokens; `service/history/workflow_heartbeat_notification_worker_control_queue_test.go`
checks replacement capability. `api/respondworkflowtaskcompleted/api.go` rejects
a superseded start with NotFound. These are source expectations, not paired results.

Optional `heartbeat_replacement` adds four exact markers per owner after the 13
controls. Start capable A, then fail explicitly (B capable, false or absent) or
let start-to-close expire (B capable). B always supplies a distinct nonempty
queue and worker key. Require attempt 2, distinct token and request ID, stored
B queue or cleared queue, and no execution row change on stale A completion.
Wait for both Matching control polls. Only B may receive the first signal with
its exact token, and only if capable. Count sends through close, including the
second signal. Check persisted failure/timeout linkage, retry completion, both
signals, one linked close and no captured category-7 row for the workflow.

This tests routing of **new** inputs after replacement. It does not assume
History revokes a previously dispatched command or require cancellation of an
in-flight RPC. Attempt 1 deliberately receives no signal: new events between
attempts can turn a transient retry into an ordinary task. No eager, sticky,
cross-owner or worker-side stale-command behavior is inferred.

## Verification request

`t3/history-heartbeat-replacement-run` enables the unchanged 835c3d47 fixture
on push. Require both owners to pass all 13 controls plus three `retry=failure`
markers and one `retry=timeout` marker. The latter requires a persisted
start-to-close timeout at event 4, not a polling deadline or worker failure.
The reusable workflow also requires reload and rollback. Result pending.
