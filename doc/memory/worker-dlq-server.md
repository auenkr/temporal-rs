# DLQ worker replacement with server history and retry timers

Based on [the SQL transcript comparison](worker-dlq-driver-handoff.md) at
`57f6be3cdf9380bd721f279490ce7aa015eea8bf`. The new [server comparison](../../evals/worker-dlq/server_test.go.inc)
starts the pinned Go `6f1263af4e13f70502187053004d4680d582e043`
`temporaltest` server on loopback. Its ephemeral SQLite store owns Temporal
history, mutable state, Matching and retry timers. Synthetic History and
Admin destinations use private PostgreSQL and MySQL tables. The server
cases never read the harness journal or sleep to enforce retry delays.

## Ownership and transport

One randomly generated test namespace, per-case workflow queues and one
case at a time isolate the fixed DLQ activity queue. The supervisor checks
the exact run on all manually polled tasks. Each child exits before the
next starts. Go uses a [workflow-only SDK worker](../../evals/worker-dlq/server_worker_test.go.inc)
with its sticky cache disabled. Rust uses a [fresh Run](../../rust/crates/temporal-worker/src/dlq/tests/comparison/replacement.rs)
with the full server workflow task starting at event 1. The supervisor
relays the task and completion as protobuf. It strips a local piggyback
progress probe before sending the Rust completion. Go uses server queries.
A fresh Go worker also queries every closed run. Final history checks
verify the alternating workflow identities, successful activity attempt
numbers and absence of workflow task failures or task timeouts.

The [first server exercise](https://github.com/auenkr/temporal-rs/actions/runs/53288094644)
reached Rust after Go, then saw attempt two after the 15 second activity
timeout. Run emits an eager preference and this workflow-only transport
had no slot for the returned activity. The relay now clears the preference
and rejects any unexpected returned tasks. The standard Rust worker already
[checks slot and queue eligibility](../../rust/crates/temporal-workflow/src/worker/eager.rs).
No production change was needed.

The supervisor polls one activity attempt, passes the server input and
attempt to the opposite language from the scheduling workflow task, then
alternates languages on retries. Go invokes pinned component methods and
Rust dispatches the registered dedicated handler. A committed synthetic
write or delete can return Unavailable. The relay sends a retryable failure
for the current task token. DescribeWorkflowExecution must report the same
activity, next attempt, previous failure and maximum ten attempts. The
scheduled timestamp minus the last completion must match the policy within
5 ms. The next server start must be no more than 1 ms early. This checks
server scheduling separately from poll latency.

## Evidence

[Actions job 165029886544](https://github.com/auenkr/temporal-rs/actions/runs/53289318594/job/165029886544)
passed at `af22eb3e0236034a9b407236f834a3ea53ad65f7` with an empty formatting
patch. [Artifact 18463092242](https://github.com/auenkr/temporal-rs/actions/runs/53289318594/artifacts/18463092242)
includes eight `evals-dlq-*.pb` histories, `server.log` with all 24 retry
intervals, `workers.log` with activity PIDs and the `sgr` and `srg` effects.
Both starting orders on both destinations matched the previous SQL traces.

* Merge history records attempts 1, 3, 3, 1, 1, 1. Re-enqueue used 100 and
  120 ms, delete used 100 and 200 ms. Progress moved from zero to three
  only after the first acknowledged delete, then to four with last ID 3.
  IDs 0 through 2 each committed three times. ID 3 committed once. ID 4
  survived. The second read preserved cursor `00ff80`.
* Standalone purge records attempt 3 after the same delete retry intervals.
  The first delete removed three messages, then both retries removed zero.
  The query returned last ID 2 and count zero. ID 3 survived without Admin
  calls.

The Rust transport is a test relay with single-page histories. It does not
exercise production polling, cache eviction, ownership fencing, concurrent
workers, server replacement, network partitions or a real DLQ. Lost replies
are injected after SQL commit. The server receives explicit failures, not
worker crashes. The documentation-only successor records this evidence.
