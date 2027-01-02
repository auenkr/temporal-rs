# Default Worker migration generation

Based on `58960e410cbeb1bcd4de0f4abb5f7cc8ba81d386` and Go `6f1263af4e13f70502187053004d4680d582e043`.
Go's `service/worker/migration/activities.go` implements `GenerateReplicationTasks`.
The embedded sharded activities inherit it. `fx.go` supplies both default
compatibility registrations and the two dedicated activity registrations.

`Global::with_migration_generation` adds those two activities to a normal
`temporal-worker` build. It requires an existing `evals-migration-*` read
group, a pinned nonzero namespace UUID and exactly one named `evals-*`
replica. Inject the namespace registry and the History and Admin services
through `migration::GenerationServices`. The handler checks registered global
namespace identity and replica membership. Local tasks, other targets and
broadcast generation are excluded. Rates must be positive and at most 1000.
The queue validator expects these names only when explicitly bound. No server
selector, poller, migration workflow or default admission is added.

Go sends namespace ID to History and namespace name to Admin. The route is
selected once per attempt by `WORKER_GENERATE_MIGRATION_TASK_VIA_FRONTEND`.
Both use a preemptable namespace caller and ten seconds per RPC. Each call
costs one token, then successful replies incur the smaller of transition
count and history length, or at least one token per thousand events with
`WORKER_ENABLE_HISTORY_RATE_LIMITER`. An execution NotFound is complete.
Other errors end the attempt. A heartbeat is the completed zero-based index,
so retry starts at the following execution. This differs from user-data
seed's inclusive page index. A lost acknowledgement can repeat a write.

The Actions comparison runs the pinned SDK activity first, then the Rust
queue registry. Both record service calls in-process. The Rust test uses the
real namespace registry over synthetic persistence. Neither polls Matching.
The four registrations each exercise both routes, a transient error after
NotFound, retry with the prior checkpoint, an already complete page and an
undecodable checkpoint. The trace includes caller headers, execution and
archetype, target, last heartbeat and failure. Rust separately checks denial
before dispatch to the downstream services.

Still open are production admission, live routed RPC and replication delivery,
local V2 generation, verification, sharded batch processing and the rest of the
default queue inventory. Rust History's `engine/reset/repair.rs` accepts the
workflow archetype and rejects standalone generation. A recorded archetype
in this comparison only establishes forwarding. The Admin RPC resolves names
again, so namespace replacement during a call needs separate coverage.
