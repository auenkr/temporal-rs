# Activity heartbeat and completion by ID

Base `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7`. The existing
`frontend_activity` checks public ById calls and terminal status codes. The
new `history_activity_by_id` scenario calls History directly with Go's
`tasktoken.NewActivityTaskToken`, empty scheduled event and omitted run ID,
as in `go/service/frontend/workflow_handler.go`. The workflow stays open to
distinguish missing activity errors from a closed workflow.

`go/service/history/api/activity_util.go` resolves missing by-ID activities
before attempt validation. A wrong attempt on a scheduled-event token uses
`consts.ErrActivityTaskNotFound` instead. Rust heartbeat previously returned
one generic message for both. It now shares the completion lookup. This is
a source comparison; Actions must still verify wire behavior.

The paired workflow runs fresh PostgreSQL databases with Go peers. The
initial owner writes progress, Go reads and replaces it, the original owner
reads it and completes, and Go checks the final history. Both live owners
reject a modified poll token with the wrong attempt. Both terminal owners
reject late heartbeats and completions using the by-ID and original poll
tokens. Check the persisted heartbeat, absent final activity row, exact result,
started/scheduled event links and single follow-up workflow task. The stale
attempt is synthesized, not a timed-out worker. This does not cover forced
completion before polling, standalone activities, replication or failover.
