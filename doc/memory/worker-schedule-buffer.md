# Schedule overlap decisions

Go resolves unspecified policies at consumption time in
`service/worker/scheduler/workflow.go`. Keep the original buffered entry intact
when carrying it forward. An updated default may change its next decision.
The initial idle non-overlapping start is provisional. A later cancel or
terminate replaces it. With a running execution both flags can be set, and
either suppresses all concurrent starts. Buffer-one shares the waiting list
with buffer-all and cancellation requests.

The worker compatibility overlay calls Go's own resolver and ProcessBuffer
for all buffers of length zero through four with seven policies, eight
defaults and both running states. The 44,816 rows encode request IDs in order,
both flags and skip counters. Rust also checks manual and preview behavior for
limited actions. Consuming a limited scheduled action increments the internal
conflict token. This port covers deterministic decisions only. Workflow task
handling and CHASM persistence still require integration.

At Go pin 6f1263af4, frontend.disabledScheduleValidations can include
`scheduler-overlap-policy` for a namespace. A worker taking over a schedule
can therefore see an unknown persisted default even with validation enabled
today. Preserve the raw protobuf integer through resolution. The generated
Rust accessor maps unknown values to unspecified, incorrectly charging a
SKIP when a start inherits that default while another execution runs.
Go's buffer.go switch drops that start without counting a skip. An idle
first start still runs and explicit known policies still win. Default 999
adds 5,602 oracle rows. This comparison exercises decisions only, without
changing validation or running a live replacement.

Version selection accepts an override between the default and version 14,
applies a nonnegative ceiling, and retains any higher previously recorded
version. Preserve the raw ceiling even when it has no effect. Version 3
stopped tracking overlapping starts as running, but kept them in recent
actions. The overlay also compares 17,340 transitions and 24 combinations
of tracking version and recent-action retention using Go's recordAction.

## Isolated scheduler workflow

The SDK Core activation loop reconstructs StartScheduleArgs per run and
passes the updated args to continue-as-new. The initial patch is consumed
once. A pending manual start must resolve before the handoff. The isolated
eval runs both scheduler workflows against a Go cluster, triggers a real
target while paused with no remaining actions, restarts each worker, and
compares the describe response with the target run across continue-as-new.

Rust currently uses a regular StartWorkflow activity on the isolated queue.
Go records a local activity marker and mutable side effects. Histories with
these different command sequences cannot be exchanged mid-run. Keep the
scheduler off system queues until marker replay, compiled specs, recurring
timers, backfill, watcher refresh, and CHASM handoff are implemented. The
legacy protobuf continuation is separate from CHASM persistence.

## Local activity marker boundary

Go SDK v1.51.0 internal/internal_event_handlers.go serializes ActivityID,
ActivityType, ReplayTime, Attempt and Backoff as JSON in the LocalActivity
marker data. Backoff is an integer number of nanoseconds. Failure is on
the event itself, while a successful return uses the result detail. Go
looks up a pending execution by ActivityID and checks ActivityType.

SDK Core v1.4.0 crates/protos/src/protos/constants.rs hardcodes
`core_local_activity`. Its external_data.LocalActivityMarkerData requires
a sequence and uses a different JSON shape. ScheduleLocalActivity cannot
select Go's marker name or metadata. A reader for Go history is useful for
reconstructing the result but does not change Core's replay state machine.
The isolated eval forces a retry of the Go scheduler's StartWorkflow, reads
the original marker in both languages and checks the continuation input
against the marker's target ID and start time. No history is rewritten.

## Native workflow-task handoff

The separate `--schedule-handoff` path uses the generated WorkflowService
RPCs and is restricted to dedicated evaluation queues. Go initializes a
paused schedule and records its version 12 completed next-time cache. After
Go stops, Rust accepts one trigger on a full, non-sticky history. It records
the next SideEffect (ten stable request UUIDs), the first LocalActivity
result and the updated ScheduleInfo memo. The side effect and local activity
counters are independent and start at one in the Go SDK. The workflow task
completion includes the original poll token.

The eval then starts a fresh Go worker that fails the test if it executes
StartWorkflow again. It checks Go's describe result, the actual target
execution, the identity and command events of the Rust worker task, and
Go's continuation. The direct handler does not support arbitrary histories,
repeated actions, timers, mixed queries, or CHASM schedules. This experiment
is separate from the SDK Core worker and is never registered on system queues.
