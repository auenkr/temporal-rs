# Direct workflow pause and unpause

Separate branch from `68ee3ba3`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
The existing `pause.go` and `frontend_pause_time.go` mutate through Frontend.
The audit at `af0c30bb` had no structured rows for either direct History RPC.
The activity comparison `52062508193` passed separately; it is not evidence
for workflow pause. Shared activity run `52064991824` was reported queued.

`history_workflow_pause` starts one workflow without polling its scheduled
task. Two rounds use explicit then omitted run IDs. Each owner pauses and
hands off to the other, who replays with a changed reason, then unpauses.
The all-Go leg uses the same two replacements. Go's `pauseworkflow` accepts
only a matching nonempty request ID as a replay; `unpauseworkflow` rejects a
second unpause even with the same ID. Both validate reason length first.
Check exact status protos, empty successful responses and persisted pause
metadata against the original event, including its timestamp.

The buffered pause follows the undelivered task failure. Verify its cause and
scheduled ID, no pending task while paused, both worker-may-ignore flags,
cleared metadata and one normal attempt-one task after unpause. No activity,
in-flight worker, completion, replication or failover scenario is involved.

The scoped Actions runner compares 16 RPC and six state records per leg,
with separate PostgreSQL databases, verified binaries and Go peers. Retrieve
`history-workflow-pause` for the revision, JSON and ordered logs. Results
pending; a failed Go control leaves Rust untested.
