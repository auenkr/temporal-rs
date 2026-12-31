# Closed snapshots with an unstarted activity

Dispatch `history-state-backfill.yml` with `cancellation=activity-pending`.
The worker schedules one activity and completes the workflow in the same
response. Completion of the workflow task is event 4, the activity schedule
is 5, and workflow completion is 6. Both senders retain ActivityInfo keyed
by 5 in batch 4, attempt one, no start and no timer status. The activity
has a three-attempt retry policy; the workflow has none.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` builds ActivityInfo
from the schedule in `go/service/history/workflow/mutable_state_impl.go`
(`ApplyActivityTaskScheduledEvent`). `refreshTasksForActivity` in
`go/service/history/workflow/task_refresher.go` skips non-running workflows.
Rust ordinary event replay generates an activity transfer and then an
activity timer. Closed snapshot recovery instead reconstructs the pending
row from the schedule, compares the complete protobuf with the snapshot
before publication and skips both kinds of work. Ordinary replay is unchanged.

[Focused run 52884868895](https://github.com/auenkr/temporal-rs/actions/runs/52884868895)
at `706dbe593` passed 26 Rust tests and all four Go/Rust sender/receiver
pairs. Two deliveries preserved current ownership, exact history, branch
and full activity state with one successful fetch. PostgreSQL insert
triggers saw no standby activity dispatch, retry timer or timeout task.
Rust rejected a wrong batch, started ID, changed attempt, extra row and
wrong queue without publishing the run. A changed activity ID on replay
was rejected and the original snapshot still replayed successfully.

This is not support for running workflows, previously started activities,
multiple pending activities, prior retries, sessions, workflow build ID
routing, children, cron, linked runs or mixed pending operations.
