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

Actions `52175618066`, job `161340817662`, artifact `18002178123`, passed at
`ec479cf28811022c1fc7e32ae6d02b6168f6acc2`. `eager-paused` passed on pinned
all-Go (132.9 ms) and Rust History with Go peers (120.6 ms). These are single
observations, not a performance comparison. Both lanes passed the ten-scenario
reporter: six inline grants, six Matching starts and twelve completions. No
production change was needed.

M2: apply the fixture on `ff79cb84c`. If `eager-mixed` is already present,
append `eager-paused` to the fallback list and matching reporter order without
replacing mixed-grant assertions. The totals above exclude that independent case.
