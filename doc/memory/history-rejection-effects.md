# History rejection details and persistence

M6 confirmed no additional rejection probes beyond the frozen windows.
`historyConn` recorded code and message, not `google.rpc.Status.details`.
`checkRemoteMethods` checked nil replies and persisted mutable state after
three calls together. `directSystemNexus` discarded cancellation replies and
checked a later successful start, not an immediate before/after snapshot.

`history_rejection_effects` isolates the six existing negative requests on
each History implementation, with Go peers and the Nexus direct config.
Require a nil response and full status proto equality to Unknown with exact
message and no details. After each rejection compare the control workflow's
database mutable state and namespace execution, current execution, CHASM node
and run-linked history node rows including PostgreSQL xmin. The synthetic
cancel token has no live target. This does not rule out transient effects,
queue writes, external calls or changes outside those rows. No success credit.

Targeted paired Actions evidence pending.
