# Ordinary PEERS child workflow task identities

The original PEERS rejection in run 52448770251 has no task identity.
The controlled comparison in 52456207099 established the late-reply
behavior. This follow-up observes the ordinary SDK without holding tasks.

Use the shared History peer overlay and the child hook together.
The hook copies the strict row to child-tasks.jsonl with workflow ID,
run ID, scheduled and started event IDs, attempt and the service error
code. It does not serialize tokens or command payloads. The full report
keeps the original status and message for the strict comparison.

The termination policy case remembers the child run ID and close event
from its existing close-only read. After the trace window closes and
peer proof completes, the runner reads that run's persisted history into
child-events.jsonl. These additional reads are outside scenario latency
and strict RPC counts. Only IDs, event types, links and a parent-close
reason check are retained.

Run the child checker on the results directory. It requires the same
multiset of child completion calls as calls.jsonl, including duplicates.
For a parent-terminated run, termination before pickup has no completion.
After pickup, the scheduled and started IDs must link to the completed
or failed task and its observed reply. A rejected completion needs a
matching terminated run, a failed task and typed NotFound with the exact
message. Other shapes fail validation and require investigation. A trace
window ending before a worker replies cannot establish the reply.

## Paired evidence

[Joint Actions 52459125950](https://github.com/auenkr/temporal-rs/actions/runs/52459125950/job/162283474052)
passed on `c8e1f8d552c8a145a74f38123faf33941d8ba006` from `7dd31d295`.
Artifact 18119274304 contains 22 child task records per side. Go run
`01a2c067-8da3-71c7-b5e1-a8d6b87d97b6` and Rust run
`b0baa891-7f1a-4ae9-9232-95579499be98` each had one completion reply
for attempt 1. Event 4 completed schedule 2 and start 3. Event 5
terminated the child by parent-close policy.

This focused run exercised child_workflow and queue_executors through
the ordinary overlay. Neither child lost the race or closed before
pickup. The complete inventory was not rerun. Preserve the original
unmatched rows and frozen totals. For integration take `1faaa1129`
(equivalent to `f733ad58a` here) once, then `c8e1f8d55` for the shared
hooks and Describe checks. The joint branch has notes at `a74be4147`.
