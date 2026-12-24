# M2 history queues

The queue and scheduler foundations from fc1b4c4 merge with shared startup a005f50.
Wrap the rate limiter with NamespaceStateGate so every submission, including busy workflow
retries, checks current namespace state before consuming capacity. Unknown namespaces pass
through. Only retention, transfer deletion and close with delete-after-close bypass deletion.
Visibility deletion is a separate task and has no exemption.

ActiveStandbyExecutor takes a workflow-key lookup because Go routes by workflow ID. Resolve
the cluster again on execution even after assigning priority. A missing entry means active.
The synchronous callbacks need a cached registry view. Do not block a Tokio worker on by_id.
The shared priority fixture in evals/internal/historyqueues exercises Go's real assigner and
Rust's task_priority, including an unknown wire number.

Recovered f84cfa2 adds QueuedTask, DLQ rules and persistence, and registry routing. The
executor returns metric tags and active status alongside the result. Scheduling uses cached
lookup while execution can await the registry. This foundation preceded the readers and checkpoints below,
category executors, namespace cache wiring, discard metrics and startup integration. The Go
passive replication test hook is not implemented.

## M3 and M6 integration

The follow-up combines the M3 controller (c5d16f5) with the M6 integration through
807938a. M3's Category and DataBlob are now the History types too. Pass serialized tasks
directly to the DLQ manager and use the category fields. M6's WorkflowEngineFactory in
be14775 wraps an Arc<dyn EngineFactory> in its queues field. Supply QueueEngineFactory
there. Its closure builds a map of QueueOptions per shard. Each category needs its own
monitor and rescheduler. The host must start the shared scheduler before creating shards
and stop it after all shards stop. Only register categories with real executors.

M3 creates the engine before acquisition and then calls notify_all_queues. Wait for the
first notification before consulting the high watermark. A timer query widens the end by
one millisecond and clears both task IDs, then checks the decoded keys against the exact
half-open range. Reader shrink retains the earliest pending or unloaded key. A failed
checkpoint leaves the completion count for the next attempt. Shutdown cancels pending
executables and releases the shard. It can replay uncheckpointed work on restart.

The priority and acknowledgement files in evals/internal/historyqueues are shared
expectations checked by independent Go and Rust tests. The acknowledgement fixture covers
two readers, half-open ranges, gaps and the exclusive high watermark. Rust also tries both
checkpoint encodings. This is not a cross-language persisted-store round trip. The shard
retry test uses an in-memory store and an executor that fails once. The history-compat
workflow compares mutable-state traces. The default service eval compares two Go servers.

Remaining work includes concrete category executors, host construction in the service
binary, persistence range deletion, scheduled lookahead, reader rate limits, slice
mitigation and Go-equivalent checkpoint cadence. The current loop polls and checkpoints
after each batch. Replication and in-memory timers need their own paths.

## Production background integration on fde652f

M6's 31b9419 owns History registration, the transfer executor and the shared
scheduler. M2 adds timer and visibility QueueOptions to the same per-shard
factory. Unsupported kinds return DependencyNotCompleted and can consume
pending capacity. Workflow task timeouts validate schedule, stamp, attempt and
global version, then persist the timeout and next schedule together. Visibility
writes release the workflow lease before calling SQL. User, activity and run
timers, visibility deletes, retention and replication remain separate work.

The earlier workflow_timeout_visibility run 51510867485 compared one Go run
and one Rust History run with Go Frontend, Matching and Worker. Both observed
running visibility, a timeout, attempt two and completed visibility with eight
events. That run did not restart History.

workflow_timeout_restart holds a SHARE lock on executions_visibility in the
isolated eval database before workflow creation. Kill History after the first
poll, discard any blocked writer, verify no row exists, restart History and
require running visibility on a newer shard range. Replay the original start
request directly against History and try a competing request ID before expiry.
Only the first should reuse the original start. An expired completion must be
rejected while attempt two is live. This isolates History's duplicate checks
from Matching. It does not imply exactly-once dispatch.

The separate queue_crash scenario on worker/m2-sql-handoff gates the Go
Matching reply after acceptance. A second acceptance proves repeat dispatch.
A stale SQL shard write must be fenced by range. A single five-event history
alone cannot identify where duplicate delivery was suppressed. Use the Go
IsTaskAcked result on persisted shard bytes for the queue checkpoint. Default
Go shard update intervals can exceed the one-minute observation window, so
the crash scenario supplies shorter intervals to both implementations.
