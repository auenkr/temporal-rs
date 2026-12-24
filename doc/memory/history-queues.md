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
lookup while execution can await the registry. Still needed are readers and checkpoints,
category executors, namespace cache wiring, discard metrics and startup integration. The Go
passive replication test hook is not implemented.
