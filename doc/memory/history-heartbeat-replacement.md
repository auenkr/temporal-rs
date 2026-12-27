# Workflow-task retry with a replacement worker

Isolated probe 835c3d47 on deacedc6. `history_heartbeat_capability` checks same-start
replay and inline inheritance. Matching recovery changes the task but retains the
worker queue. Neither proves routing after a failed or timed-out attempt.
Pinned Go `tests/workflow_heartbeat_notification_test.go` covers transient and
timeout retry tokens; `service/history/workflow_heartbeat_notification_worker_control_queue_test.go`
checks replacement capability. `api/respondworkflowtaskcompleted/api.go` rejects
a superseded start with NotFound. These are source expectations, not paired results.

Isolated option `heartbeat_replacement` adds four exact markers per owner after the 13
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

## Combined candidate: t3/history-heartbeat-21-candidate

The coordinator confirmed isolated 52076960140 queued at 09c673a7. This is not
a pass or a combined run. The combined candidate is manual only, with no new
trigger. The sole selector is `history_heartbeat_dispatch`; replacement is no
longer optional. Do not use the isolated boolean or its branch-specific caller.

On M2 retain capability gating once. If missing, take sender 90a50a79 then
selector checks deacedc6. Apply metrics c46c41df, successor tokens 7bbab943
(equivalent to 2f57260f, choose one), then the combined replacement delta on
321221db (notes-only parent above 7bbab943). It already includes the fixture
from 835c3d47; do not also pick that commit or any isolated push trigger.

Each owner must independently satisfy four signal controls, six activity/child/
timer controls, two faults, one recovery, four inline/speculative × first-input
cases and four replacements. Exact full-line counts reject repeats. A fresh
set per trace requires 21 distinct expected lines. Retain the five Go and three
Rust metric tests, both owner manifests, reload and rollback before accepting
the reusable output. The 120-minute job budget does not extend the three-minute
scenario deadline. Live reload, scripted withdrawal and metadata remain separate.
