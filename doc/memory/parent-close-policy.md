# Worker parent-close processor

The dedicated Go queue is `temporal-sys-processor-parent-close-policy`. The workflow
receives `ParentClosePolicyProcessorChannelName` signals, schedules one activity per
batch, then checks for another buffered signal. It closes when that buffer is empty.
The Go server passes a JSON struct to the default SDK converter. Its outer keys include
`ParentExecution` and `Executions`, the embedded protobuf uses `workflow_id` and
`run_id`, and each detail uses `WorkflowID`, `NamespaceID` and `RunID`.

The Rust implementation in `rust/crates/temporal-worker/src/parent_close.rs` registers
the workflow and activity separately on the system workflow compatibility runtime.
The activity passes the parent to History, targets the current run by workflow ID, and
checks the child's first execution run ID. Child-only enforcement requires both parent
IDs. Legacy requests omit the parent. Missing children and namespaces are ignored,
and other local errors retry with a 10 second initial interval, factor 1.7 and five
minute cap. The workflow consumes the next signal after a terminal activity failure,
as in Go. The system high-priority background caller takes the target namespace name.

## Live comparison

Run Worker compatibility on Actions. The overlay in `evals/worker/testdata` injects
a live History connection into Go's original ProcessorActivity. Use the internode
dialer so gRPC status details become Go service errors. With a raw connection a
missing child can incorrectly trigger a retry instead of allowing the batch to proceed.

TestParentCloseHandoff starts real children with the parent's automatic policy set
to abandon. This isolates the processor from inline History enforcement. Signal with
start sends a missing child, terminate, request-cancel and abandon. Only the first
workflow poller runs until ActivityTaskScheduled. It stops, the test sends a legacy
request for an independent workflow, and a worker of the other implementation takes
over workflow and activity polling. The test checks worker identities, timeouts,
activity completion counts, cancellation and termination metadata, and completion
of the abandoned child after an explicit signal. Both directions use a Go cluster.

## Scope

The Rust example accepts only an eval namespace and isolated queue. Its Frontend
polling is internal worker transport and its History calls are private server RPCs.
The Go SDK supplies the application and controller. No Rust application client or
endpoint changed. Production global polling and shared queue eligibility remain
guarded. Global startup is integrated separately by the Worker owner.

The [Worker compatibility handoff step](https://github.com/auenkr/temporal-rs/actions/runs/51706688895)
passed both directions on `3c530677` with two scheduled and completed activities per run.

## History dispatch and remote delivery

The active transfer queue uses `system.enableParentClosePolicyWorker` and the parent
namespace's `history.parentClosePolicyThreshold`. The default is ten pending children,
including children with abandon policy. Filter abandon only after that decision and
avoid empty batches. Below the threshold History applies the actions directly. At
the threshold History releases the lease, resolves legacy missing namespace IDs,
skips deleted namespaces and sends one batch to the system queue. A resetter
termination with a reset run ID and pending-child reset enabled must keep the children
for reconnection. A normal close that races a later reset still processes its children.

The server supplies `Forwarding::new` with the current cluster, dynamic config and
a remote Frontend resolver. Register with `register_activity_with_forwarding` to group
NamespaceNotActive details by active cluster. The original registration entry point
still returns the error when no resolver was provided. Each destination gets one
SignalWithStart RPC with the original parent, the affected children, a fresh request
ID and a 400 ms deadline. The workflow slot is chosen from
`history.numParentClosePolicySystemWorkflows`. The local call includes the nil
argument passed by the Go SDK. Remote delivery omits input and sets the sending
cluster's worker service identity. Resolution and delivery errors fail the activity
so its retry policy applies.

The threshold comparison swaps the History process after all children start and
checks child event identities. Nine and ten children each include one terminate
and one cancel. The rest are abandoned and must still accept a completion signal.
The remote comparison drives real processor activities against loopback gRPC
fixtures for inactive History and a remote Frontend. It checks grouped payloads,
request IDs, caller identity, deadlines and the activity attempt after an outage
and a timeout. This exercises the forwarding protocol without running two
replicated clusters.

[Worker compatibility](https://github.com/auenkr/temporal-rs/actions/runs/51713700903)
and [CI including the eight-way matrix](https://github.com/auenkr/temporal-rs/actions/runs/51713340986)
passed on `13dfa91f`. Both History implementations used `history-service` at nine
children and `temporal-sys-parent-close-policy-workflow` at ten. Both processors
forwarded terminate and cancel together, omitted abandon and completed on attempt
three after Unavailable and deadline expiry. Both live Worker handoffs passed.

## Two-cluster comparison

Dispatch namespace-smoke.yml with `parent_close=true` on the comparison branch.
The four jobs use M6's global restore process launcher with separate PostgreSQL
databases and membership rings. They cover Go and Rust History independently
on active and standby. The matrix labels sender and receiver refer to HistoryV2
replication from active to standby. The parent-close RPC goes the other way.
Go Frontend, Matching and global Workers run in both clusters.

The application creates a parent and three open children in a global namespace
owned by active. The source processor runs on a private queue in a local namespace
on standby. The source History must answer NamespaceNotActive with the active
cluster even for a workflow which never existed. Termination must check namespace
ownership before acquiring a workflow lease, as request-cancel does. Otherwise
NotFound on a standby that has yet to replicate the run silently drops the action.

Each source implementation runs during a real active Frontend outage. Restart the
Frontend only after a transport or deadline failure appears in the pending activity.
The replacement process must belong to the whole test context so it survives the
first subtest. The Go activity needs a logger even for failures. A nil logger can
turn an expected delivery error into a panic which the SDK also retries.

Use one workflow slot on the source to make the real destination system workflow
discoverable. Read both histories with redirection disabled. Require a retried
source activity, one destination signal for the parent containing only terminate
and cancel, successful processor completion, the processor identity on child
termination and cancellation, and normal completion of the abandoned child on
an explicit signal. This checks forwarding and recovery with real services.
The source resolver uses the known loopback peer address. Dynamic remote cluster
discovery and global Rust worker startup are covered separately.

[Two-cluster Actions run 51721809785](https://github.com/auenkr/temporal-rs/actions/runs/51721809785)
passed all four History pairings on `e6c72e62`. In all eight source trials the
destination refused the first connection, both processors succeeded on attempt
two, and the recorded child outcomes were terminated, canceled and completed.
All four standby probes returned NamespaceNotActive for a never-started run.
The comparison includes the M6 HistoryV2 base `75ab82f6`.

## Integration with Worker recovery

The integration commit `d4d72fc2eefc9ab76b87ca1faace4f54a3f0f26b` combines the
live comparison and its notes with `bff3031e`. Three Actions runs passed on that
same commit.

- [Worker compatibility](https://github.com/auenkr/temporal-rs/actions/runs/51725581826)
  passed the processor handoffs and the deployment-version and deployment-controller
  takeover reads. Those reads had reported RST_STREAM CANCEL on the earlier base.
- [Live two-cluster comparison](https://github.com/auenkr/temporal-rs/actions/runs/51725581697)
  passed all four History pairings. All eight source trials recovered on attempt
  two and verified the destination signal and all three child outcomes.
- [CI](https://github.com/auenkr/temporal-rs/actions/runs/51725581880) passed both
  the check job and the standard eight-way service matrix.
