# Local standalone ID reuse after operator termination

Base `34217422c` covers acknowledged cancellation. Workflow termination and
passive conflict termination do not exercise the local standalone operator
RPC, previously a Rust stub. Go's Activity.Terminate deduplicates by request
ID before checking terminal state; applyTerminated records reason and identity
without waiting for a worker acknowledgment.

Compare termination against cancellation on the same Go peers. Require old
close time and exact failure before and after replacement, termination replay
and distinct-request rejection, closed start replay, one distinct successor,
unchanged SQL on stale completion and cancellation acknowledgment, and explicit
and current run outcomes. No replication or concurrency claim. Pending Actions.
