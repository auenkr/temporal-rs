# Paused workflow eager activity eligibility

Base `ff79cb84c`, Go `6f1263af4e13f70502187053004d4680d582e043`. Go's
`ApplyWorkflowExecutionPausedEvent` changes status immediately and leaves an
already started workflow task intact. Its completion can schedule an activity:
`handleCommandScheduleActivity` suppresses both eager and ordinary dispatch
while paused. This differs from pausing an individual activity.

`history_eager_peers` adds `eager-paused` with namespace-only pause enablement.
Poll the first workflow task, pause that run, then request eager scheduling.
Require no inline task, paused description, one scheduled attempt, completed
workflow task, no activity start and zero Matching rows at the pre-resume
snapshot. Unpause before polling; require a durable Matching row, correlated
first delivery, result and exact history counts. The snapshot is not continuous
queue monitoring. Existing positive and negative controls remain required.
Paired Actions verification pending; no production change.
