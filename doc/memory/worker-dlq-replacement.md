# DLQ activity process replacement on disposable SQL

Base `555119e6468e3ee889cb16d6cc9cb3d07698d97b` established
[scoped routing](worker-dlq-routing.md). The [Actions comparison](../../.github/workflows/worker-dlq-activities.yml)
uses Go `6f1263af4e13f70502187053004d4680d582e043`, PostgreSQL 17.5 and
MySQL 8.4. Each database has separate scratch tables for each language
and operation. No Temporal server, live queue, selector or poller participates.

## Process boundary

The [Go SDK test environment](../../evals/worker-dlq/replacement_test.go.inc)
executes the pinned workflow. Each activity invocation launches a fresh
copy of the Go test executable with serialized arguments. That process
calls the pinned component and exits. The parent waits for exit before
returning the result or Unavailable to the SDK. The [Rust driver](../../rust/crates/temporal-worker/src/dlq/tests/comparison.rs)
replays full synthetic workflow history in a fresh Run each task. It sends
scheduled protobuf payloads to a [new test process](../../rust/crates/temporal-worker/src/dlq/tests/comparison/replacement.rs)
per attempt, waits for exit, then consumes its result. The child registers
one scoped route and dispatches the dedicated activity handler.

The [synthetic destinations](../../evals/worker-dlq/destination.py) run one
SQL transaction per RPC. Writes commit before the child receives a lost
reply indication. Verification checks distinct activity process IDs,
ordered calls, source `from`, target `to`, replication category 3, shard
assignment, blob bytes, the inclusive boundary and the surviving ID 3.
The Go and Rust parent drivers stay alive. Replacement covers activity
processes and excludes server failover, process termination mid-transaction,
concurrent ownership and recovery of a production workflow host.

## Timing and effects

The Go SDK test clock can skip timers. The wrapper waits out any remaining
backoff from the previous failure on a monotonic clock using the pinned
Go policy. Rust uses the retry policy emitted by the workflow command and
sleeps after child exit. Both check elapsed time before launching a retry.
The trace compares requested milliseconds and the logs retain actual
elapsed intervals. This measures real waits in the harness. Production
server scheduling, queue latency and network timeouts remain unmeasured.

Merge reads IDs 0, 1 and 2. On each of the first two attempts both shard
writes commit and the second reply is lost. A third full delivery succeeds.
SQL therefore contains nine downstream rows for three messages. Delete
starts only after the successful attempt. Its first call deletes three
rows and loses the reply. The second deletes zero and loses the reply.
The third returns zero. The merge query counts the three inputs. Standalone
purge has the same delete sequence and reports zero processed because Go
uses only the acknowledged delete count. Both queries report last ID 2.
Purge never reads or enqueues. No production retry or progress logic changed.

## Evidence

[Actions job 165007861423](https://github.com/auenkr/temporal-rs/actions/runs/53282392799/job/165007861423)
passed at `7e2f58b4bd47d08041f7e2be094a190ae0800578`. The four SQL traces
matched across engines and languages. All 24 measured delays met the
minimums of 100 then 120 ms for AddTasks and 100 then 200 ms for delete.
All were within one millisecond of the requested delay on this runner.
That upper bound is an observation only. The existing in-memory comparison
and Worker library Clippy also passed. [Artifact 18460631009](https://github.com/auenkr/temporal-rs/actions/runs/53282392799/artifacts/18460631009)
contains worker process IDs and monotonic timestamps in `workers.log`, the
four normalized SQL traces, actual waits in the per-engine logs and an
empty formatting patch. The follow-up commit adds only this document.
