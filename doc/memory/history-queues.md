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

The queue-checkpoints workflow runs three Rust processes with an in-memory shard store.
Only the serialized shard and transfer rows cross process boundaries. Go decodes them,
checks IsTaskAcked, converts the queue state and reserializes the tasks between owners.
The first owner leaves the second delivery pending. Its replacement must run only that
task. The last owner must execute neither. This exercises codecs and process restart,
without a database driver, a live lease race or a real Matching dispatch.

A test clock held fixed must also set shard_first_update_interval to zero. In run
51509113839 the first two owners completed tasks and forced updates by task count.
The final owner had no work, so the initial time gate prevented its checkpoint.
