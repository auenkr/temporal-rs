# History service

Port of `go/service/history` (about 120k lines without tests) and the CHASM framework `go/chasm`.
Paths below are relative to `go/service/history` unless they start with `go/`. Facts were read from
the pinned Go source. Statements about Rust that no CI run has confirmed are marked as plans.

Crates: `temporal-chasm` (framework, transition history) and `temporal-history` (everything else).
History depends on chasm, never the other way round: chasm defines its own task output and a backend
trait that mutable state implements.

## How a request changes a workflow

1. A workflow ID hashes to a shard; the membership ring maps the shard to a host. The host's shard
   controller owns a shard context (`shard/`).
2. The handler takes the workflow lock through the workflow cache (`workflow/cache`) and loads
   mutable state from the database if it is not cached (`workflow/context.go`).
3. `StartTransaction` sets the current failover version. A workflow task that was started under an
   older version may have to be failed and flushed first, then the transaction starts again.
4. The handler calls `Add*Event` methods. Each builds an event in the history builder and applies it
   to mutable state with the matching `Apply*Event`, which also generates tasks. Replication and
   rebuild call only `Apply*Event`.
5. `CloseTransactionAsMutation` (or `AsSnapshot`) turns the changes into a write, see below.
6. The shard assigns task keys, adds its range ID and writes everything in one database transaction,
   after the history nodes were appended.
7. On success, queues and long polls are notified. On error, the cached state is cleared.

## Shards and fencing

- A shard context is Initialized, Acquiring, Acquired, Stopping or Stopped. Only Acquired serves
  writes.
- Acquiring increases `RangeId` with an update conditioned on the previous value. Every write is
  conditioned on the range ID, so the previous owner fails with `ShardOwnershipLost` and stops.
- Task IDs come from the range: `range_id << range_size_bits` up to the next range. A new owner
  therefore always allocates higher IDs than the previous one. When the range is used up, or before
  any renewal, in-flight task writes are drained first.
- After a write error (`handleWriteErrorLocked`):
  - Errors from an older range ID are returned unchanged, without changing the shard's state.
  - Errors that prove nothing was committed are returned as they are: the condition failures, run
    already exists, invalid request, transaction size limit, resource exhausted, not found, and
    append history timeout.
  - `ShardOwnershipLost` stops the shard.
  - Any other error has an unknown outcome. The shard is reacquired to get a new range ID, so that
    the unknown write either is visible to later reads or can no longer happen.
- A task stays pending in the request tracker until its write has a definitive result. Queues do not
  read past the lowest pending key (`GetQueueExclusiveHighReadWatermark`); otherwise they could skip
  a task that is committed late.
- A scheduled task gets its fire time rounded up to the next millisecond. If that is below the
  shard's minimum scheduled time, it is moved to one millisecond after the minimum. A new owner
  starts that minimum from the queue states stored in the shard record.

## Workflow cache and locking

- The key is namespace, workflow, run, archetype and shard owner UUID. The UUID changes when the
  shard is acquired, so state cached before a shard moved away and back is not reused.
- One lock per run, with a high and a low priority. API callers stop waiting shortly before their
  deadline, background work after a fixed timeout; both get "workflow is busy".
- The current run of a workflow ID is locked through an entry with an empty run ID, which is always
  cleared on release.
- Release with an error clears the state. Release without an error of a dirty state is a bug: Go
  clears it and panics. Rust must do the same, because the next caller would persist the changes.

## Mutable state

- Persisted: execution info and state, maps of pending activities, timers, children, external
  cancels and signals, signal request IDs, CHASM nodes, buffered events, checksum, next event ID and
  record version. Not persisted: indexes, the update registry, query registry and speculative
  workflow tasks.
- `Condition` (next event ID) and `DBRecordVersion` guard every write in addition to the range ID.
  A record version of 0 means an old record that is guarded by the next event ID only.
- State and status change only along the transitions in `mutable_state_state_status.go`.
- The approximate size counts encoded sizes and 8 bytes per numeric map key. Limits and storage
  usage depend on it, so it must match Go.
- The checksum is a CRC32 over `MutableStateChecksumPayload` with sorted IDs and node paths. The
  message has no maps, so Rust and Go bytes are the same. A mismatch on load is only logged by Go.

### Closing a transaction

The order matters; each step uses results of the earlier ones.

1. Check that the policy (active or passive) fits the cluster that owns the current version.
2. Workflow task: enforce the limits on buffered events, schedule a task if an HSM event asks for
   one, convert a speculative task to a normal one.
3. Mark the CHASM workflow component dirty when the workflow closes; CHASM prepare.
4. If anything is dirty: time skipping.
5. Finish the history builder: assign IDs to buffered events, form batches, get one transaction ID
   per batch, update references to buffered events, add the last event to the version history.
6. CHASM finish: serialize nodes, generate physical tasks, adjust the size.
7. If anything is dirty: advance the transition history, handle an unknown transition, update the
   last running clock.
8. Stamp the versioned transition on changed records; add tombstones for deleted ones.
9. Tasks: limiter release, reset, HSM, collapse of visibility tasks, CHASM retention, activity and
   user timers, regenerated timers after time skipping, replication.
10. Accrue storage usage, count the transition, compute the checksum, increase the record version.

The passive policy generates no events, no version history items and no replication tasks.

## Events and buffering

- While a workflow task is started, most new events are buffered with event ID -123, because the
  worker decides on the history it was given. Workflow finish events and events caused by the
  workflow task itself are not buffered.
- Buffered events get their IDs when the workflow task ends. Activity and child finish events are
  moved behind the others, so that a started event always precedes its finish event.
- Buffered events are persisted in a separate buffer. References to them (started event IDs, request
  IDs) are updated when the final IDs are known.
- Events are immutable once a batch is written. A batch is one history node, addressed by its first
  event ID and a transaction ID; the highest transaction ID wins, which hides nodes of failed writes.
- Mutable state keeps only IDs of scheduled and initiated events. The event cache (`events/`) loads
  the events themselves.

## Tasks and queues

| ID | Category | Order | Executor |
|---|---|---|---|
| 1 | transfer | task ID | pushes to matching, starts children, signals, closes |
| 2 | timer | fire time, task ID | timeouts, retries, user timers, retention |
| 3 | replication | task ID | read by remote clusters |
| 4 | visibility | task ID | visibility store |
| 5 | archival | fire time, task ID | archivers |
| 6 | memory timer | fire time, task ID | never persisted: speculative workflow task timeouts |
| 7 | outbound | task ID | Nexus and callbacks, grouped by destination |

- Tasks are hints. Before acting, an executor loads mutable state and drops the task if it does not
  match any more (version, attempt, stamp, state machine reference). Executors must be idempotent.
- A queue has readers; a reader has slices; a slice is a key range and a predicate. Splitting moves
  slow namespaces or destinations to other readers. The scopes are stored in the shard record, so
  predicates must be serialized the way Go does it.
- A checkpoint first deletes the completed range of tasks and then stores the queue state. A crash
  in between is safe because processing a task twice is safe.
- Standby queues wait until replication has caught up, and give up after a delay.

For the queue stage (M6.4), from the persistence layer (M3, on `wip/m3-persistence` when this was
written, so check the names again; details in persistence.md):

- `PersistenceError::UnknownFieldsConflict` is terminal: a stored message with unknown fields in a
  repeated element could not be written back safely. Send the task to the DLQ and do not retry it. API
  handlers return it as an error. Never drop the fields and continue.
- The history service must run `DlqMetricsEmitter`.

## Workflow tasks

- At most one is pending. States: none, scheduled, started. The attempt counts failures.
- After the first failure the task is transient: its scheduled and started events are not written.
  They are created when the task completes.
- A speculative task delivers updates without writing anything. It lives in memory only and is lost
  when the shard moves or the state is cleared. If other events arrive it becomes a normal task. A
  completed speculative task whose updates were all rejected is discarded without a trace, unless
  the worker returned commands or too many other events were delivered with it
  (`skipWorkflowTaskCompletedEvent`).
- A sticky task queue lets the worker reuse its cached workflow; a timeout falls back to the normal
  queue.

## Workflow updates

- An update moves through created, admitted, sent, accepted and completed, or to aborted. The
  "provisional" states exist while a transaction is not yet persisted; effects are applied on commit
  and undone on rollback.
- A newly admitted update exists only in memory. It is lost when the registry is cleared and the
  caller retries. Accepted and completed updates are in history and mutable state. So are updates
  that a reset or conflict resolution admitted again, with an `UpdateAdmitted` event.
- Waiters use futures and do not hold the workflow lock.

## HSM and CHASM

- HSM (`hsm/`) is the older tree of state machines below the workflow, stored in
  `execution_info.sub_state_machines_by_type`. It serves callbacks and Nexus
  operations.
- CHASM (`go/chasm`) is its replacement. An execution is a tree of components stored as separate
  nodes with encoded paths. The root component determines the archetype; a workflow is one of them.
  Executions of other archetypes have no history events.
- Both exist side by side. Dynamic config decides for each new Nexus operation or callback where it
  is created, and existing ones stay where they are. Both have to work, permanently, for workflows
  that were started earlier.
- With `EnableChasm` off for a namespace, Go uses an empty tree and does not read stored nodes.
- Component and task types are stored as numeric IDs that are hashes of their names. A node of an
  unknown type must never be dropped or rewritten.
- Transition history (`go/common/persistence/transitionhistory`) counts state transitions per
  failover version. Each record stores the transition that last changed it. State-based replication
  and stale reference checks rely on it.

## Replication and NDC

- A failover version identifies the cluster that was active. Version histories record which versions
  wrote which events; the branch with the highest version wins, others are kept.
- Event-based replication applies events to the right branch and rebuilds mutable state from history
  if the branches diverge (`ndc/`). Events of the losing branch are reapplied where possible.
- State-based replication sends mutations or snapshots of mutable state, selected by versioned
  transition, and backfills events.
- `replication/` streams tasks between clusters, tracks acknowledgements and applies flow control.

## Invariants when shards move between Go and Rust

A violation corrupts data or loses work, often without an error.

1. Condition every write on the range ID that was current when its task keys were assigned.
2. Never keep serving after `ShardOwnershipLost`. After an unknown write outcome, get a new range ID
   before reading or writing the workflow again.
3. Take task IDs only from the owned range, with Go's range size.
4. Never read a queue past a pending write.
5. Write all queue states that were in the shard record, including categories, readers and
   predicates this server does not know. If they cannot be understood, do not acquire the shard. The one exception
   is Go's `trimShardInfo`, which removes replication readers of clusters that are gone.
6. Preserve everything in a loaded record. Rust drops unknown protobuf fields by default, see
   [protobuf.md](protobuf.md); a Go server of the same version writes only fields known here, but a
   newer one may not. So everything that is read, changed and written back stays in `Stored<T>`
   (M3): execution info and state, pending items, buffered events, CHASM metadata, and events
   that are applied and stored again. Change the message in place; a message taken out of `Stored`
   may be read but not stored. Measure it with `Stored::encoded_len`, which counts unknown fields
   like Go; the message inside does not. `Stored::to_blob` fails if a repeated element with unknown
   fields was changed or removed. The transaction must then be aborted and the stored record left
   as it is.
7. Reject a record that cannot be handled before changing it. Return an error; never write back a
   partial state.
8. Clear the cached state after every failed or uncertain write.
9. Generate the same tasks as Go. A missing timer or transfer task leaves a workflow stuck forever.
10. Assign event IDs, batch boundaries and versions like Go. SDK workers replay them.
11. Checksums, sizes and the record version must match, or the other implementation reports
    corruption or refuses the write.
12. Use the same hashes: workflow ID to shard, CHASM type IDs, limiter and outbound groups.

## Namespace lookups

Go reads namespaces inside mutable state with `GetNamespaceByID`, which goes to the database if the
cache misses. Mutable state is synchronous in Rust, and `Registry::cached` cannot tell "not cached"
from "does not exist". A miss must therefore never be treated as "not found": the default retention
would delete a closed workflow too early. The rule for all lookups below: the async caller loads the
entry with `by_id` or `by_name` before the operation and passes it in. If it is missing, the operation
fails with a retryable error of its own and the caller starts again from clean state.

| Lookup in Go | Used for | If it does not exist |
|---|---|---|
| `task_generator.go` `getRetention` | delay until a closed workflow is deleted | default retention, only after a real `NamespaceNotFound` |
| `task_generator.go` `getTargetNamespaceID` | tasks for child, cancel and signal targets, by name | error |
| `mutable_state_impl.go` `closeTransactionHandleWorkflowResetTask` | bad binaries for auto-reset | error |
| `mutable_state_rebuilder.go` | parent namespace ID in old start events | error |
| `transaction_impl.go` (4), `context.go` (3) | metrics, notifications, limits; async code, can call `by_id` | see each call |

Go's registry reports every failed lookup as not found. The Rust registry reports the real error on
purpose, so that a database outage does not select the default retention.

## Caller of background work

Persistence rate limits depend on the caller name, type and origin, which travel in the task-local
scope of `temporal_common::headers` (M2). Do not add caller parameters. Code that does not run for
a request (shard controller and shard tasks, queue readers and executors, timers, replication) must
set its own caller where Go calls `headers.SetCallerInfo`; this applies to M6.2, M6.4 to M6.9. The
scope does not cross `tokio::spawn`; use M2's helper if a spawned task acts for the same request.

## Stages

Line counts exclude tests and mocks. "M6.1" is the milestone's first stage.

| Stage | Content | Go packages | Needs |
|---|---|---|---|
| M6.1a | Tasks, history builder, events | `tasks` 3.3k, `historybuilder` 2.8k, `events` 0.5k, `go/common/checksum`, `go/common/persistence/transitionhistory` | M0 |
| M6.1b | Mutable state, transactions, updates, rebuild, workflow cache | `workflow` 23k, `workflow/update` 2.1k, `workflow/matcher` 0.7k, `workflow/cache` 0.6k, `interfaces`, `consts`, used parts of `configs` | M6.1a, M3 types |
| M6.1c | HSM and CHASM frameworks | `hsm` 1.4k, `go/chasm` 11.3k | M6.1a |
| M6.2 | Shard context and controller, engine, notifications | `shard` 4.8k, `notification`, `configs` 1.1k, `vclock`, `events` notifier wiring, engine files of the root package | M6.1, M3 stores, M1, M5 namespace registry |
| M6.3 | API handlers | `api/**` 20k, `handler.go`, `circuitbreakerpool` | M6.2 for running, M6.1b for writing |
| M6.4 | Queue framework | `queues/**` 8.6k | M6.1a; M6.2 for running |
| M6.5 | Active and standby executors for transfer, timer, visibility, archival, memory timer | root `*_queue_*.go`, `deletemanager`, `archival` | M6.2, M6.4 |
| M6.6 | HSM components and the outbound queue | `hsm/callbacks` 1.2k, `hsm/nexusoperations/**` 3.9k, root outbound files | M6.1c, M6.4 |
| M6.7 | CHASM engine and component libraries | `chasm_engine.go`, `go/chasm/lib/**` 28k | M6.1c; M6.2 for the engine |
| M6.8 | NDC | `ndc` 10.2k, `api/replication` | M6.1b, M6.2 |
| M6.9 | Replication | `replication/**` 14.9k, `api/replicationadmin` | M6.4, M6.8 |
| M6.10 | Service wiring in `temporal-server`, evals with Rust history | `fx.go`, `service.go` | M6.2 to M6.6 |

`hsm/dummy`, `hsm/hsmtest`, `tests`, `go/chasm/chasmtest`, `go/chasm/lib/tests` and
`queues/queuestest` are test helpers and move with the tests that use them.

In parallel after M6.1: M6.2, M6.4 and the libraries of M6.7 (one worker per library: activity,
nexusoperation with callback, scheduler, workflow, the rest). M6.3 can be split by API once the
engine interface of M6.2 exists. M6.5, M6.6 and M6.8 follow in parallel; M6.9 and M6.10 come last.
A Rust history host must not own shards of a cluster until M6.2 to M6.6 are complete: a shard whose
queues do not run stops all its workflows.

## Rust design

- One `Task` struct with a `TaskKind` enum instead of one struct per task type. An unknown stored
  task type is an error.
- The type of an event follows from its attributes (`EventAttributes`), so the builder has one
  generic `add` instead of about 50 functions with positional arguments.
- The history builder panics on misuse where Go does, because continuing would corrupt history.
- The notifier delivers directly instead of through a goroutine, because delivery never blocks. A
  subscription ends when it is dropped.
- The event cache keys include the shard UUID, like in Go.
- Mutable state is synchronous. Loading events, the only I/O it needs, is done by separate async
  functions.
- `start_transaction` takes the current namespace and settings, because Go reads both live. The
  namespace also answers the lookups by ID (retention, reset) until the transaction closes.
- After an error, mutable state must be dropped and loaded again.
- The caller of a write must pass the size of the written events to `add_history_size`. In Go the
  persistence manager changes the shared record instead.
- External payloads are counted by scanning the encoded event with its descriptors, because there is
  no payload visitor.
- `SyncVersionedTransition` tasks take their time from the shard clock; Go uses the wall clock.
- The engine and the queue executors hold `Arc<dyn HistoryService>` and `Arc<dyn MatchingService>`; see
  `plan.md`.

## Stand-ins for shared packages

Marked `TODO(shared)` in the source. Remove each when its replacement is on main.

`common/links`, `common/callbacks`, `common/priorities`, `common/enums` and the validation of requests
and time skipping from `chasm/lib/workflow` go to `temporal-validation`, `common/nexus` goes to
`temporal-nexus` (both M5). Do not port them here. In return, M5 needs `NexusCompletionHandlerURL` and
`UnpackNexusCallbackToken` from the CHASM framework, so port those first in M6.1c.

Mutable state now emits M3’s generic WorkflowMutation<Task> and WorkflowSnapshot<Task> directly.
The CHASM maps stay empty while from_record rejects runs with CHASM nodes.

`tasks/serialization.rs` is the only serializer of history tasks; `temporal-persistence` stores the blobs
as they are. The shard assigns the task keys and then serializes, never before.

## Hashes

Use `temporal_common::shard::workflow_shard` for shard IDs and `temporal_common::farm` for every other
FarmHash, never the `farmhash` crate directly: version 1.1.5 differs from Go for some key lengths.
Go uses `farm.Fingerprint32` in these places, all in later stages:

- `chasm/registrable_component.go` (`GenerateTypeID`): component and task type IDs. They are
  **persisted**, so they must match exactly.
- `service/history/replication/fx.go` (slot of a low priority task) and `sequential_queue.go`.
- `service/history/notification/timeskipping_notifier.go`.

## Status and gaps

| Go package | Status |
|---|---|
| `tasks`, `historybuilder`, `events` | ported with the Go unit tests; no comparison with Go yet |
| `go/common/checksum`, `go/common/persistence/transitionhistory` | ported with the Go unit tests |
| `workflow` | partial: all events of a run except the ones below, transactions, continue-as-new, retry and cron, rebuild from events, task refresh, event loading, applying replicated mutations, snapshots and activities. Missing: see "Before the engine can start" |
| everything else | missing |

- Workflow rules are not ported: an activity retry in a namespace that has any fails with
  `Error::NotPorted`.
- Metrics are missing: notifier, and mutable state except for activities
  (`history-activity-metrics.md`).
- Transactions leave out what needs CHASM, HSM or time skipping. Since Go's defaults give every new
  workflow a CHASM root node, Rust refuses to load records written by Go until M6.1c is done.
- `encoded_len` in prost differs from Go's `proto.Size` for map entries whose key or value is empty.
  Such an entry makes sizes, and so storage usage, differ slightly. The comparison with Go may allow
  for exactly this cause, not for a general tolerance.
- The size limit for activity failures does not count unknown fields inside a failure, because
  `Stored` measures only whole records.
- `go/tests/testdata` does not exist. Recorded histories for tests are in
  `go/service/worker/scheduler/testdata/` and
  `go/service/worker/workerdeployment/replaytester/testdata/`.

### Before the engine can start

Missing parts of `workflow`, and what they block:

| Part | Go source | Blocks |
|---|---|---|
| Workflow context: load, create, update, conflict resolution, size limits | `context.go`, `transaction_impl.go` | the engine and every API handler |
| Workflow cache and lock | `cache/cache.go` | the engine and every API handler |
| CHASM tree and HSM nodes in mutable state | `go/chasm`, `hsm` | every run written by Go, callbacks, Nexus operations |
| Time skipping, migration to CHASM, workflow rules | `mutable_state_impl.go` | only runs that use them |

The shard context and controller need only the task types and M3's stores. The engine can be written
against the context and cache interfaces, but runs nothing before they exist.

- Updates: the workflow context owns an `update::Registry` next to mutable state. It must create a new
  one when `failover_version()` differs from the current version, clear it when it unloads mutable
  state, and run the `effect::Buffer` after the write. Waiting needs no workflow lock.
- Queries: mutable state owns its `QueryRegistry`. Unloading is dropping it, which answers the waiting
  requests with "buffered query cleared". A request that stops waiting drops its `BufferedQuery`.
- The async caller has to ask matching for the version to check for continue-as-new before it starts
  a workflow task (`version_to_check_for_continue_as_new`).
- `HistoryReader` in `events/cache.rs` stands in for M3's execution manager.

### What mutable state needs from CHASM and HSM

For M1, who ports both into `temporal-chasm`. Read from the Go source, nothing of it is built yet;
change what does not fit and tell M6. Mutable state calls the types directly, no trait is needed on
this side.

In Go the tree holds a pointer to mutable state, and mutable state owns the tree. In Rust the backend
is an argument: mutable state takes the tree out of itself, calls `tree.method(&mut self, ..)` and
puts it back. While the tree is out, backend methods cannot ask it anything, so the tree must not
rely on `IsWorkflow` or on the archetype that Go's `AddTasks` reads: it knows its archetype itself.
All methods are synchronous. After an error the caller drops mutable state with the tree.

**CHASM tree** (`interfaces/chasm_tree.go`). Records use
`temporal_persistence::manager::execution::ChasmNode`. The metadata must stay in its `Stored` from
load to write, and a node of an unregistered type must be written back unchanged.

| Method | Called |
|---|---|
| `from_db(nodes, registry)`, `new_empty(registry)` | on load and for a new run. No nodes means a workflow without a root |
| `archetype_id`, `is_dirty`, `is_state_dirty`, `speculative_transition_failover_version` | dirty checks, task attributes, unloading |
| `prepare_close(backend, is_active)` | after the workflow task step, before `is_state_dirty` is read. Can add events |
| `finish_close(backend, is_active, principal)` | after event IDs are final; returns updated nodes and deleted paths, both by encoded path |
| `close_if_clean(verify_only)` | instead of a transaction, only for archetypes other than workflow |
| `snapshot(min_transition)`, `partitioned_snapshot` | snapshots, the checksum (paths only), replication |
| `apply_mutation`, `apply_snapshot` | replicated state; tombstones arrive as deleted paths |
| `refresh_tasks`, `terminate`, `is_stale` | refresher, size limits, stale references |
| `component_by_path` with a read-only or mutable context | typed access to the root |

Later stages also need `each_pure_task`, the side effect methods, memory wake-ups (executors, M2) and
time skipping (M6). Mutable state counts the size of each node as path length plus encoded size, on
load and after `finish_close`, so the returned nodes must be the ones that are written.

**Backend for the tree** (`NodeBackend` in `go/chasm/tree.go`). A trait in `temporal-chasm`; M6
implements it for `MutableState`:

- Reading: execution info and state, workflow key, namespace, current version, next transition count,
  current versioned transition, approximate size, `now`, `has_any_buffered_event(filter)`, and the
  three settings `ChasmSkipPersistenceEnabled`, `ChasmLogicalTaskCountAlertThreshold` and
  `ChasmDLQScheduledPureTaskOnValidationEnabled`.
- Writing: `add_history_event(attributes)` returns the event, whose type follows from the attributes;
  `update_state_status`; `delete_physical_pure_tasks(max_time)`; `add_tasks`; the memory timers.
- `add_tasks` takes a type of `temporal-chasm`, because `Task` lives in `temporal-history`, which
  depends on this crate. It needs what Go puts into `tasks.ChasmTask` and `ChasmTaskPure`: category,
  visibility time, destination and `ChasmTaskInfo`.
- Completions (`GetNexusCompletion`, `GetNexusUpdateCompletion`) and `LoadHistoryEvent` read events
  from the database. Keep them out of the synchronous trait: the async executor calls them on
  mutable state's `EventLoader`.

**Workflow component** (`go/chasm/lib/workflow/workflow.go`). Go writes this root for every new run by
default (`EnableCHASMWorkflowRootOnStart`), so it is part of the first step, not of the later
component libraries. Needed for interchange: `Workflow::new`, its lifecycle state read from the
backend, and the registration of the root with its four child maps (callbacks, Nexus operations,
incoming signals, updates), so that the nodes load. Mutable state then calls
`add_incoming_signal_event`, `update_incoming_signal_event`, `has_incoming_signal_event`,
`set_callback_attachment_event_reference_event_id`, and, once the callback library exists,
`add_completion_callbacks`, `add_update_completion_callbacks`, `reject_update`,
`process_update_callbacks`, `process_all_update_close_callbacks` and `process_close_callbacks`.
Until then a run whose tree holds callbacks or Nexus operations is refused.

**HSM** (`hsm/tree.go`, `hsm/registry.go`). The nodes are a field of the execution info
(`sub_state_machines_by_type`), which is `Stored`. So the tree keeps only its cache, the dirty flags
and the operation log, and works on `&mut` that map; it must not hold a copy of the nodes. Mutable
state needs:

| Method | Called |
|---|---|
| `is_dirty`, `op_log` (compacted), `clear_transaction_state` | closing: tasks, tombstones of deleted nodes |
| `child(path)`, `walk`, node data, transitions, `Collection` | stamping transitions, refresh, callbacks |
| `InternalRepr`, `InvalidateCache` | replication writes nodes directly, see `applyUpdatesToStateMachineNodes` |
| Registry: machines, task serializers, event definitions (`Apply`, `CherryPick`) | rebuild applies events of unknown types through them; closing serializes tasks |

A task offers type, deadline, destination, `validate(ref, node)`; a machine offers `regenerate_tasks`.
Its backend is a subset of the one above plus the workflow type. The timer groups
(`state_machine_timers.go`) and `generateSubStateMachineTask` stay in `temporal-history`.

M6 connects both when they are on main; the refusals are the uses of `Error::NotPorted` in
`workflow/mutable_state`. Useful to land first: the tree with `from_db`, `snapshot`,
`prepare_close`, `finish_close` and the workflow root. That alone lets Rust load runs that Go wrote.

### Open tests

- When M3's crate is on main: a record with unknown fields survives a full read, change and write of
  mutable state. If `Stored::to_blob` fails, the transaction is aborted and nothing is written.
- With the CHASM registry: compare the type IDs of all registered components and tasks between Go and
  Rust.

### M6 resume — comparison and workflow cache

Run 51485047814 exposed Go map iteration in SyncActivity tasks, worker cancellation
commands and tombstones. Compare the contents with multiplicity, retaining task key
positions and tombstone batch boundaries. Go's UnpauseActivityWithReset clears
heartbeats after nested retry regeneration. Clearing them first can change the
nested size delta when ResetHeartbeats was already set. The Go overlay now lives
under evals/history/testdata so go mod tidy skips the overlay packages. The
history compatibility action builds them against the pinned server.

Create one workflow::cache::Cache per shard acquisition. An empty run locks the
current pointer. acquire_run releases that lock before locking the concrete run.
A Lease owns the context until release. Drop it on any error or cancellation.
load uses ExecutionManager and preserves the DB record version. FlushBeforeUse
requires writing the failover mutation and starting another transaction. The
caller still needs the shard write path to assign keys, fence writes and notify
queues. Capacity counts entries or bytes via the shared pinned LRU. Pagination buffers remain open.

### M6 shard follow-up

The independent comparison in Actions run 51500110605 replayed 3,000 Go
traces (169,503 steps, 67 operation names, 18,791 mutation closes, 4,305
snapshot closes, 27,552 reloads, 16,584 matching error outcomes). Run
51500840172 passed 3,005 including the five fixed regression seeds. These
compare server mutable state in memory, not RPCs or database implementations.

The shard follow-up uses M3 c5d16f5. Lease::persist consumes the lease,
submits a single-run create or update to ShardContext, applies assigned timeout
keys, close task IDs and history bytes to the cached state, then commits
effects. Dropping the future or an error discards the lease. The Go replay
also passes records through Stored and buffered event codecs at close and
reload. The shard test uses an in-memory store with the real ExecutionManager,
injects a future protobuf field after create and inspects the encoded update.
Atomic multi-run writes, conflict resolution and pagination are still open.

### SQL round trip on the M3/M5 integration branch

TestRustHistoryMutableStateRoundTrip in evals/history/testdata/persistence
uses the Go SQL execution manager to create a running workflow, the Rust
execution manager and MutableState to change its sticky queue and add a signal
request, then Go again to check DB record version, signal IDs, the original
queue and unknown protobuf fields on both execution columns, execution stats
and the version history item. This complements the older manager-only
TestRustUnknownFields. It runs in the persistence matrix on SQLite, PostgreSQL
and MySQL. The test shard only supplies a local clock and cluster identity.
The signal request advances LastRunningClock even without a history batch.
The fixture reserves one clock ID in the shard range and rejects emitted tasks or events.

### Engine API follow-up

WorkflowApi is a per-shard API surface for matching validity checks, reset
sticky queue and remove signal mutable state. A future vector clock only
triggers an ownership check if cluster and shard IDs both match. For an
implicit current run which has closed, reread the pointer under its own lock.
Go returns a retryable error when that pointer moved. ResetStickyTaskQueue
changes the cache only. RemoveSignalMutableState commits an active mutation.
Standalone activity component validation and server startup
registration remain open. HistoryHandler implements four tonic HistoryService methods.
WorkflowEngineFactory wraps the existing queue factory and forwards notifications and shutdown.

In the shard fake, a failed conditional update goes through the execution
manager's trim_history_node path. Its read_history_branch needs an empty
page when no history nodes were stored. An unimplemented read panics in
the detached write and hides the original condition failure.

### Worker deployment registration dependencies

M4 routes generated HistoryService requests using the outer namespace ID
and the annotated workflow ID. For DescribeWorkflowExecution it is
request.execution.workflow_id. For ExecuteMultiOperation it is the outer
workflow_id. The handler resolves that shard once for the whole request.

1. Port service/history/api/describeworkflow/api.go. Split the consistency
   check from WorkflowApi::running so a closed run can be described. Resolve
   an omitted run under the current-pointer lock and recheck if closed.
   The deployment client checks workflow_execution_info.status for Running
   and treats NotFound as absent. Return the full config, pending items,
   callbacks and extended info, including memo and search attributes from
   visibility when relocated. Clone response fields before releasing the lease.
2. Port the start and update handlers, then api/multioperation/api.go. Check
   active namespace first. Require exactly two operations in start/update
   order. Use one lease and a single atomic write with update effects, handling
   retries against an existing run. The deployment client requests Completed
   and retries successful incomplete responses. Preserve operation-specific
   failures, attach a missing start vector clock as in handler.go and return
   both response variants. Never dispatch two independent RPCs.
3. Exercise Go deployment registration against the Rust handler, including
   missing, running and closed deployments, duplicate request IDs, update
   rejection, and rollback after a conditional write failure. Keep these
   two methods unimplemented until their dependencies are available.

### Start and first workflow task

worker/m6-start builds the History routes from Shared and an injected queue
factory. Start persists a normal first task, RecordWorkflowTaskStarted reads
the persisted history, and RespondWorkflowTaskCompleted supports a single
complete-workflow command. The shard test uses the real manager with in-memory
rows and retries the same poll. This is not yet an end-to-end worker test.
The CLI still needs the concrete queue factory and dispatch to Matching.
Unsupported work includes versioned/limited dispatch, eager execution,
termination on conflict, multi-command workflows, long polling and paging
for large task histories. A Go frontend needs the current-state/history
read path to wait for a result.

### First mixed-service workflow

The server uses a shared client bean and FIFO worker pool. Each shard owns a
transfer reader, monitor and rescheduler. Release the workflow lease before
AddWorkflowTask because Matching can call RecordWorkflowTaskStarted on the
same run synchronously. The dispatch clock uses the transfer task ID. Other
transfer kinds still wait for their executors. A root close without children or deletion needs no further RPC. No
timer or visibility processor is registered yet. The health probe also uses
Go's temporal.api.workflowservice.v1.HistoryService alias.

Run evals.yml with history=rust, scenario=workflow_complete and iterations=1.
Both sides start an SDK workflow, return an input-dependent payload and read
back five ordered event IDs and types. A default CI eval uses Go on both
sides and is insufficient evidence of Rust dispatch. History reads use the
current branch and check the continuation against it. Long polls temporarily
recheck the cache every 200ms for up to 10s without holding the lease.
Versioned transfers, sessions, active/standby failover, archival reads and
full workflow commands are outside this first eval.

History readiness must run asynchronously because Running starts membership
only after Service.start returns. Both the tonic service name and Go alias
wait for Controller.initial_shards_acquired. Join the readiness task before
marking the service unavailable to avoid racing drain. ClientBean creates
its History client eagerly, so even startup tests serving other roles need
a History resolver in the configuration.

Run 51508931073, job 159185377779, commit fe59d5d passed the first focused
mixed-service eval on PostgreSQL. Logs show frontend=go history=rust
matching=go worker=go and workflow_complete passed once on each side.
The case verified SDK input/result and the five history events. This run
used upstream h2. Keep M5's experimental authority changes and probe in the
separate integration experiment until independently required.
### Go workflow CHASM handoff

History keeps persistence-manager CHASM nodes (Stored metadata and opaque
data) in MutableState. Ordinary updates leave their upsert/delete sets empty.
Snapshots and to_record carry the map, and checksums include sorted paths.
An empty map or a single default workflow root with absent or zero-length
state can close a transaction. Child nodes, unknown metadata, other types,
tasks or nonempty state require the runtime and block both close paths
before Lease::persist calls the shard. State sync with local nodes is
also blocked. Never clear the node map to bypass this guard.

The history_handoff dispatch option runs repeated workflow_complete cases,
then restarts the selected History binary and swaps to Go on the same DB.
It checks process identity, membership removal, the persisted shard range,
node counts and direct paginated reads. A second workflow starts in Go on a
fresh queue with no worker until takeover. Its persisted CHASM node count
is measured, never normalized. The default production matrix remains full.

### Embedded activities

The focused workflow_activity scenario uses the production registry, Go
Matching and the SDK worker. It checks the result, one scheduled, started
and completed activity, and two completed workflow tasks. The transfer
request clock uses the task ID. An activity start creates a fresh clock,
records the request ID for redelivery and reads the scheduling event through
EventLoader. Go Matching sets activity_attempt_stamp only for standalone
component tokens. Embedded completions validate the activity ID, attempt
and version. The mutable state builder postpones retryable started events
until completion. Retry dispatch, heartbeat and sessions still need their own
handlers.

The activity branch replaces the initial 200ms polling loop with the shard's
workflow notifier. Register under the lease, drop the lease while waiting,
then reread after wake or timeout. Notify only after persistence commits and
the stored task keys are applied. The shard tests race a GetMutableState
wait with the final completion and require it to return within one second,
well before the ten-second long poll expires.

Production evals run 51511062654 job 159192336667 at 4fd5264 passed
workflow_complete ten times per selection, and history_handoff once on a
separate run per selection. Only History was registered for both rust_history
and rust_together. The first Rust-created run had zero CHASM nodes, shard 2
range 1→2→3 through Rust restart then Go. Direct reads saw five ordered
events and the exact payload. A default Go-created open run on shard 4
range 3→4→5 retained its single CHASM node while Rust started and completed
its workflow task, then Go read the closed run. That job did not test Go
writing a Rust-created workflow. The follow-up adds that reverse mutation
and requires one persisted root, comparing decoded metadata across creators
and swaps. Keep the original job evidence separate from the new assertions.
### Default root creation

The Go constructor assigns the root initial transition using namespace
failover version and count 1 (0 with transition history disabled). Applying
WorkflowExecutionStarted marks it dirty when EnableChasm and
EnableCHASMWorkflowRootOnStart are true. Serialize on first close before
advancing transition history. WorkflowState encodes to an empty Proto3 blob.
Subsequent ordinary mutations leave the root untouched. The random Go
historyref world explicitly disables CHASM, so its Rust settings do too.
The dedicated handoff suite compares initial mutations and snapshots, then
Go attaches a request ID to the Rust-created tree and reloads the change.
Activity eval 51511685981 reported RST_STREAM CANCEL at the three-minute
deadline. Earlier SDK logs showed the actionable error, versioned or
session activity. Go SDK uses UseWorkflowBuildId on same-queue activities
even when the workflow worker is unversioned. Check actual workflow
versioning and session placement, allow the compatibility bit on that
queue, and reject a different queue as Go does. The persisted activity
can therefore have use_compatible_version even without a versioned worker.

### Signals, cancellation and activity routing

Go checks UseWorkflowBuildId across queues only when the workflow has no
assigned build ID, even if it has a legacy worker stamp. Same or omitted
queue is valid. Assignment rules apply to independent activities, whereas
compatible ones route to the assigned build ID, then the legacy stamp, or
unversioned. Deployment behavior overrides these choices. Polling an
actual versioned worker still requires version and redirect handling.

Signal deduplication uses pending signal request IDs before the closed-state
check. Cancellation of a closed run succeeds. first_execution_run_id selects
the current run and verifies the chain. Both methods schedule only when a
task is needed, preserving first-task backoff for signals. The Go signal
scenario races the first task, so empty task completions must schedule
another task when the signal was buffered. The cancellation workflow starts
a long timer, cancels it, schedules a disconnected cleanup activity and
ends with CancelWorkflowExecution. The signal_cancel focused eval exercises
both through the production binaries. Timer firing and failed workflow task
recovery remain separate.

### Callback handoff

Use workflow_callback for a stored workflow-level callback. Decode its
Callbacks#key path with CHASM escaping. For callback.invoke, component
creation transition, logical transition and offset establish identity.
Older physical tasks lack a logical transition and carry their own payload.
After matching identity, validate Scheduled and attempt. callback.backoff
requires BackingOff and the same attempt. A validated task is not permission
to dispatch. Keep all callback writes blocked until transaction close and
outbound queue handling support them. Unknown children stay opaque.

Expanded handoff run 51514223294, job 159202604384, commit c682823 passed
ten completions and one restart sequence per selection. Rust and Go stored
one root with type ID 2918170192 and both transition counts 1. Protobuf
metadata matched across creators and mutations. Shard 3 ranges 3→4→5 saw
Go start, Rust close, Go reload. Ranges 6→7→8 saw Rust start, Go close,
Rust reload. Each mutation advanced next event ID 3→6. Direct paginated
rereads verified all five events and decoded the completion result.

callback_handoff uses a separate dynamic config allowing only the harness
receiver on 127.0.0.1:18988. Go starts the workflow with a Nexus callback,
Rust reads the exact run and rejects a signal before any write, then Go
finishes the workflow and delivers the callback. The harness checks payload,
state, persisted callback success and a post-delivery reload. The default
production matrix retains its original dynamic config and scenario set.

The callback reload check compares the ordered PostgreSQL CHASM rows for
the root and callback byte-for-byte across the read-only takeover. A fresh
shard range and unchanged next event ID exclude a stale host or committed
signal. After Go delivery, require changed persisted nodes and next ID 6,
then reread all five events and decode the result on the replacement host.

Production activity run 51515308798 job 159206123224 on 1700a54 passed
three iterations each of Go, Rust History, and the repeated Rust History
selection. The harness checks one scheduled/started/completed activity, two
completed workflow tasks and the result. Rust p95 was 1079.9 ms in the first
selection and 109.3 ms in the second. This sample does not prove latency parity.

For callback.invoke, inspect history_immediate_tasks category 7 while the
HTTP handler is still holding the response. Match outbound namespace, run,
workflow, destination, decoded CHASM path, component initial transition,
logical task transition and offset. The logical task holds the attempt.
After success only a stale physical task may remain. This compares the live
Go invocation after handoff. Forced regeneration is a separate fixture.
### Callback mutation boundary

close_callback_transaction is a dedicated active transaction for a single
workflow-level callback. It returns the persistence mutation and tasks
together. Persist them atomically using the run's normal DB record version.
The general write guard still rejects callback-bearing workflows.
Regeneration acts only on a missing physical creation mark and preserves
the logical transition and offset. A terminal callback has no pending
tasks. Queue delivery and history RPC wiring remain separate work.

Service callback_handoff passed 51518057685 job 159215045444 at 5c3dd8a
with one Go baseline and two mixed runs. Rust read the open run next=3,
refused a signal and read next=3 again. Go delivered the expected HTTP
result and reported success. Rust then reread the close event.

callback_retry deliberately holds the first HTTP response until checking
the outbound SQL task, returns 503 and requires a persisted backing-off
node with a future deadline. The original host owns first delivery. Swap
to Go before retry, verify the same namespace, workflow, run, path, task
identity and result, then reload on the original implementation. Only this
scenario sets callback retry intervals to 45 seconds. It exercises a single
successful workflow payload and external Nexus callbacks. It does not
cover internal endpoints, failed workflows, multiple callbacks or prove
exactly-once delivery.

Rust outbound proof 51522110239 job 159228136395 on 6361297 passed Go once
and two mixed selections. Each Rust delivery used task 3145738 transition 3
offset 1, got HTTP 503 and persisted attempt 1 with a future retry time.
Go acquired before the deadline and retried via task 4194304 transition 5
offset 1 for the original run. Go reported success and Rust reread the same
five events and completion result. The terminal duplicate observation window
was three seconds.

callback_multi identifies two callbacks by full URL because destination alone
is shared. Correlate each URL to its CHASM path, persisted attempt and physical
task before responding. Require a succeeded sibling and backing-off primary
before swapping. Verify independent terminal attempts 1 and 2 after reload.
Multi-callback CHASM transactions check the root, collection and every callback
before scheduling or external I/O. Go tree.closeTransactionUpdateComponentTasks
uses offsets starting at one across the transaction, not per callback. Paths
identify siblings even when Go's map traversal assigns offsets in a different
order. Only the earliest pure task needs a physical timer. When it fires,
resume all due callbacks and arm the next unmaterialized deadline atomically.
The three-callback handoff fixture exercises immediate success, retry success
and permanent failure after retry, stale tasks and an unknown sibling.

Signal and cancellation passed 51515829653 job 159207815063 on dd2a634:
three iterations per scenario per selection, Go baseline and both Rust
History selections. Full 51513648642 on pre-activity 31b9419 passed the
baseline and first two Rust scenarios. Remaining failures in order were
activity, signal, query, update, timer, child, continue-as-new, cancellation,
visibility and all four restart preconditions. Each restart calls the state
query before stopping a service.

Update admission uses the lease's existing registry and releases the lock
before waiting. If a workflow task is already started, admission is visible
to its completion handler, which schedules another task. New tasks carry
messages sequenced after the scheduled event. Apply protocol commands in
worker order, process unreferenced messages and reject unanswered requests
through write effects. Completion removes the live registry entry. Poll
and duplicate calls must load the stored outcome from history. The focused
update scenario checks duplicate IDs, validator rejection, accepted and
completed event counts and polling the original update after closure.

### Workflow query path

History QueryWorkflow on be6c276 buffers under the workflow lease when a
workflow task must apply earlier events. RecordWorkflowTaskStarted already
attaches the registry contents. Publish worker answers only after the
workflow task update commits. Keep unanswered entries for the next scheduled
task or unblock them to retry from current state. Direct queries release
the lease before calling Matching because non-sticky polls read History
again. Closed executions still support queries unless rejected by the
caller's condition. Session-bound queries remain unsupported. The query
selection in Evals runs the existing open-query, signal, result and
closed-query assertions from the full comparison.

All four restart scenarios begin by querying the phased workflow. The Go
worker restart also starts the per-namespace batcher. Its activity records
progress with RecordActivityTaskHeartbeat, and the workflow upserts memo
through ModifyWorkflowProperties before closing. Go IsActivityTaskNotFoundForToken
prefers a nonzero start version on both sides over the mutable last-write
version. Heartbeats persist details, time, identity and current version without
scheduling another workflow task.
For a run with no workflow task yet, Go QueryWorkflow compares the caller
deadline against start time plus first-workflow-task backoff. Rust persists
that sum as execution_info.execution_time in mutable_state/start.rs. Capture
the deadline at RPC receipt before shard acquisition. A missing deadline or
a deadline earlier than execution time returns WorkflowNotReady. Equality
can wait. This check precedes registration, so it consumes no query slot.

### Child workflow transfers

Full gate 51513648642 exposed the missing child command. Record the
initiation with the parent task completion. Start with the pending child's
stable create_request_id, record ChildWorkflowExecutionStarted in the parent
and only then schedule the first child task. A retried transfer with a known
run skips starting and retries scheduling. Never hold a workflow lease over
the History client call. Close transfers report the first child run ID and
parent initiation version. The focused child_workflow comparison validates
both histories and links the exact child run to its parent. This slice handles
ordinary same-namespace children. Outstanding parent-close policies, cron
and deployment inheritance need separate implementations.

Go's recordchildworkflowcompleted.recordStartedEventIfMissing handles a close
that arrives before the start acknowledgement. After matching the initiation
version and child workflow ID, recover the start from the initiation attributes
and the child's first run ID, then append completion for the final run in the
same transaction. Check the active namespace again after cross-shard calls.
For child initiation, cap run timeout by execution timeout and task timeout by
run timeout before recording the event. The Rust default is 10 seconds as in
engine/start.rs. Namespace-specific default overrides and reset-chain redirects
are still outside this path.

On M6 matrix e977df62, child_workflow also exercises an SDK application failure
and all three parent-close policies. The parent waits for the child start before
returning. Terminate and request-cancel address the current execution by workflow
ID, carry the first run ID and exact external parent, and set child_workflow_only
as in Go transfer_queue_active_task_executor.applyParentClosePolicy. Retry of
the first task after parent closure must still schedule a started abandoned child.
History releases its lease before dispatching close RPCs. Failure with a retry
policy, reset redirection and legacy name-only child namespaces remain unsupported.

Focused restart run 51525364650 at 4342a439 passed all four actual service
restarts once per selection, including the Go worker batcher with Rust History.
51521398131 job 159225835809 at be6c276 passed signal, timer, cancellation
and timeout/visibility twice per selection. A direct replay reused event 3
and rejected competing request IDs. A stale completion returned NotFound
and only the second attempt closed the run. Callback guard 51520847487 on
e1ab31c saw 3 CHASM rows unchanged on Rust refusal, invocation transition 3
offset 1 verified at delivery, and five ordered events reread after Go close.
The fake shard store must apply row mutations on writes. Otherwise a duplicate
activity completion evicts the lease and the next transfer reads the initial
snapshot, as seen in job 159225559310.

Update comparison 51524800306 job 159236845147 on 2091d9f3 passed three
iterations in each selection. Duplicate ID returned 2, a distinct ID
returned 4, the validator rejected negative input, and closed-run polling
returned 2. Each history contained two acceptance/completion pairs.
Go reads history.longPollExpirationInterval and the four update limits by
namespace. Abort accepted updates through transaction effects on close,
then notify remaining waiters after commit, distinguishing continuation.

A run that follows another one never goes through start_transaction, so
next_run_in_chain copies the namespace lookups of the previous run. Without
them, inherited auto-reset points made close_transaction_as_snapshot fail with
NamespaceNotLoaded, which the Go frontend shows as "something went wrong,
please retry" (run 51524767544).

### Workflow task completion, commands and failures

`engine/workflow_task_completion.rs` follows respondworkflowtaskcompleted/api.go,
`engine/commands.rs` workflow_task_completed_handler.go, `engine/command_attributes.rs`
the attribute validator, `engine/activity_failure.rs` failure, retry and cancellation.
A mistake in a command drops all changes (WriteEffects are cancelled), reloads the state
and records WorkflowTaskFailed. From the second attempt on nothing is written, so that
the task times out, as in Go. Differences from Go, all intended to be closed later:

- Updates that are left when a workflow task completes get a normal instead of a speculative
  workflow task. `update_workflow_execution` itself uses a speculative one, as Go does.
- A completion is written only if it has an event, fails or needs a new task. A speculative task
  whose updates were all rejected leaves no trace.
- Requests for eager activities are ignored: the activity goes through Matching.
- Pagination of completions is UNIMPLEMENTED if the namespace enables it.
- Search attributes of children and continue-as-new are neither unaliased nor validated.
- The history of a task returned with the completion is not paged.
- `retry_activity` writes the ActivityRetry timer, but `process_timer` still returns
  NotPorted for it and for activity timeouts. **A failed activity is not dispatched
  again until M2's timer queue handles them.**

### Starts on a workflow ID in use

`engine/start.rs` and `engine/signal_with_start.rs` follow api/startworkflow and
api/signalwithstartworkflow. A start always tries to create the run first. The
conflict of the database (`CurrentWorkflowConditionFailed`) then decides: repeated
request ID, conflict policy of a running workflow, reuse policy of a closed one.
Terminate-existing writes the terminated run and the new one in one transaction
(`Write::ContinueAsNew`). Signal-with-start loads the current run first, and keeps a
closed run locked until the new run follows it. The frontend sets the default
policies; an unspecified one is an Internal error here, as in Go.

The fake store of the shard tests checks the current record only for runs with a
first run ID, that is, runs that have a start event.

Not ported: eager start (always declined, which clients must accept), the check of
pinned versioning overrides with Matching, attached completion callbacks
(UNIMPLEMENTED until the callbacks of M1), `EnableCrossRunRequestIDDedup` (off by
default), replacement of orphaned children, time skipping.

### Resets (wip/m6-commands)

`engine/reset.rs` reads and writes the runs; `mutable_state/reset.rs` changes the state.

- The new run is a fork of the base branch at the reset point. It is rebuilt with
  `apply_events` (tasks of the replay are discarded, then `refresh_tasks`), its
  started workflow task fails with cause ResetWorkflow, and later events are applied again.
- Events for the second step come from the token of the base run, then from the runs
  that it continued as, then from the transaction that terminated the current run
  (which can flush buffered signals).
- The write is an update with a new run (base is current), a conflict resolution
  (another run is current) or two writes (the current record is gone). The caches of
  the runs are dropped afterwards.
- The reset point must be the end of an event batch. Otherwise the error is
  "this event must be at the boundary", as in Go.
- Activities record their started event only when they end. So a replay almost never sees
  a started activity, and the reset keeps activities as if they had not started.

Post-reset workflow options use the same merge as the running workflow RPC.
The reset validates operation kinds and override structure before locking the current
run. After replay, each mask applies to the result of the previous operation. Only
changes produce events, with empty identity, before scheduling the workflow task.
The reset_options comparison checks rollback, partial masks, no-ops and Go takeover.

Replay rebuilds retained Nexus operations as HSMs. Later outcomes use the HSM
cherry picker with the original event time for transitions. History gets a fresh
event with only the source type and attributes. Commands, exclusions, mismatched
request IDs, missing machines and invalid transitions produce no event. Other
errors abort reset. The reset_nexus comparison forks a Go history between the
operation start and timeout and checks the timeout attributes after Go takeover.

Legacy name-only references are loaded from the namespace registry before
applying each reset batch. Only resolve a nonempty name with an absent ID.
Go's mutable state rebuilder fills in the parent ID at workflow start. Its task
generator resolves child, external signal and cancellation targets by name.
Keep those bindings across passive close, which otherwise clears the cache
before task regeneration. Propagate lookup errors before applying the batch.

The reset_legacy comparison uses Go to create a completed parent and a failed
child. In the disposable PostgreSQL database it removes the namespace IDs
from the child's start and the parent's initiation in their original batches.
It restarts History, resets both workflows and verifies the parent ID,
namespace ID and workflow result after Go takeover. Control 51642263652
on 1a4f4202 plus the fixture failed at 18:25:59.814 UTC on 2026-12-24.
Go Frontend masked Rust History's missing namespace lookup as Internal
(hash 567fc8f0). Run 51642254060 passed all eight combinations with the fix.
Run 51644181591 adds a missing parent namespace and checks NamespaceNotFound
and the unchanged current run after Go takeover in all eight combinations.
The separate reset_refreshes_name_only_transfers_with_the_resolved_namespace
test checks the target IDs of pending transfers after passive close.

Remaining gaps include time skipping and CHASM update callbacks.
The Nexus comparison exercises HSM replay, not native CHASM Nexus storage.

Tests: `shard/tests/reset.rs`; eval scenario `reset_handoff` (evals.yml), which moves a
workflow between Go and the candidate and requires the same exact histories of both.
Its cases: base is current, base is older than a closed or running current run,
buffered signals, repeated request.

### Pauses and activity options (wip/m6-commands)

`engine/activity_control.rs` (pause, unpause, reset, new options of pending activities),
`engine/activity_options.rs` (merge by field mask, then the checks of a new activity) and
`engine/pause.rs` (whole workflow).

- An activity that waits is always sent again by an ActivityRetry timer, never by a
  transfer task. An unpaused workflow sends its activities by transfer tasks.
- A field mask may use snake or camel case. A heartbeat timeout is cut to the
  start-to-close timeout, as for a new activity.
- A workflow task that no worker has started fails when the workflow is paused
  (WorkflowTaskFailed precedes the buffered WorkflowExecutionPaused in persisted history). The unpause schedules a new one.
- The frontend refuses workflow pauses unless `frontend.WorkflowPauseEnabled` is set
  (`evals/config/pause.yaml`).

Differences from Go: the metrics of these requests are missing, and an unknown activity
is reported before a missing field mask.

Tests: `shard/tests/activity_control.rs`; eval scenario `pause_handoff`, which moves a
workflow between Go and the candidate while an activity or the workflow is paused.

### Unimplemented History surface (worker/m6-matrix 5cf6ca3f, updated on wip/m6-commands after the merge of 521a0e6f)

With the four RPCs on wip/m6-live-followup, 44 of 79 RPCs exist. Everything else
returns UNIMPLEMENTED. Uses are text matches in go/tests, only a rough ranking.

1. (Done: activity retry and timeout timers.)
2. Commands: Nexus operations. (UpsertWorkflowSearchAttributes on wip/m6-live-followup.)
3. In respond_workflow_task_completed: eager activities, pagination. A task that only delivers
   more updates is normal instead of speculative there.
4. Start: execute_multi_operation (40), eager start, completion callbacks (see
   "Starts on a workflow ID in use").
5. force_delete, raw history. (Done: get_workflow_execution_history_reverse.)
6. Versioned workflow and activity polls, versioned transfers.
   update_workflow_execution_options refuses pinned and one-time overrides, which Matching
   has to check, and time skipping.
7. (Done: pauses, resets and options of activities, pauses of workflows.)
8. rebuild_mutable_state. (Done: refresh_workflow_tasks, and the two
   verify_* checks without the resend from another cluster.)
9. Nexus operations and invoke_state_machine_method (HSM and CHASM runtime), time skipping.
10. Admin: add_tasks, list_tasks,
    remove_task, list_queues, DLQ methods, deep_health_check.
11. Replication: replicate_events_v2, replicate_workflow_state, sync_*, reapply_events,
    import_workflow_execution, stream_workflow_replication_messages, get_*replication*.


Existing methods still refuse: standalone activities, limited polls,
cross-namespace, versioned or cron children, continue-as-new of a versioned run
to another task queue, update completion callbacks.

### Describe and handoff checks on wip/m6-commands

- Go validates an embedded activity queue with an empty default name. A missing queue
  and an empty queue name both fail. Use the workflow queue explicitly in session tests.
- A reset history can span several persistence branches even with a page size larger
  than the event count. Follow the public continuation token through the last page.
- DescribeWorkflowExecution maps buffered request IDs to event ID zero with buffered
  set. It reports the reset target on the base run and the start time as the last reset
  time on the resulting run. The pause and reset handoff scenarios now check the public
  response as well as persisted state. Pending activity options come from current state,
  with normal_name set to the queue name. Rule pause descriptions use namespace rules.
- Actions 51575374248 passed the Go/Rust CHASM workflow and callback snapshot round trip
  at 8f295337. This check does not exercise the live pause or reset RPCs.
- Manual dispatch of evals.yml cancels another manual eval on the same ref. Use
  wip/m6-commands-reset for the concurrent reset_handoff run.
- Actions 51575705723 passed 3,005 Go/Rust state cases at 378b884e. Live reset
  handoff 51576212209 passed at 77f89987. In the all-Go pause baseline 51576147335,
  the poll returned the original one-minute timeout after a change to 30 seconds.
  Matching uses ActivityTaskScheduled attributes for poll responses. Check the new
  timeout in DescribeWorkflowExecution and DescribeMutableState instead.
- CI check job 159419275131 passed at 705896ab (435 History tests, five ignored).
  At 0f450cf1 the all-Go pause baseline passed, but a frontend call 259 ms after
  Rust took over got connection refused on port 7234 (51581163973). Probe the same
  run through Frontend after each swap before sending a mutation. The poll checks
  and state assertions still execute once.

### Verified after merging History main 322ae5ed

Both M6 branches tested the same commit, 764687e0. GitHub Actions passed:

- 51583747911, CI including Clippy, 435 History tests (five ignored in the
  ordinary run), Go harness checks and the production service matrix.
- 51583752879, 3,005 mutable-state cases against Go, and 51583757762, Go to
  Rust to Go workflow and callback CHASM snapshots.
- 51585794579, pause_handoff, and 51585799302, reset_handoff, including public
  descriptions across changes of History host.

The matrix does not imply coverage of the unimplemented RPCs and commands above.

### Live follow-up to 751bb476

- PollMutableState uses the same lease and notifier as GetMutableState. A missing
  run ID resolves once. The first version-history item used for comparison stays
  fixed across wakes. A poll waits only while Running, using the namespace long
  poll interval and leaving one second for the caller, as in WithDeadlineBuffer.
- DescribeHistoryHost checks ownership by namespace/workflow or by shard and reads
  both namespace index counts under one lock. GetShard reads the persisted record
  without acquiring ownership. CloseShard removes and closes an owned shard.
  The history_handoff scenario checks that a subsequent poll reacquires it with
  a higher range ID, and compares complete poll responses across process swaps.
- UpsertWorkflowSearchAttributes resolves aliases before type and size checks.
  History validates merged size before recording an event and scheduling visibility.
  Reverse history and workflow task replies need outgoing type and alias translation.
  The forward history RPC sends the internal history field, so Frontend performs
  that translation. Translating it twice loses custom SQL aliases.
- The live comparison writes TemporalChangeVersion on each host, then checks the
  next host's description, reverse events and worker replay. The shard test covers
  the custom alias AliasForKeyword01 with the SQL search attribute test provider.
- The separate callback reconciliation at c7b43f11 merges 751bb476 and M1 5d81bf25.
  The two workflow-task writes both prepare callbacks. Preserve machine scheduling
  before speculative conversion, the buffered-event flag passed to prepare_tasks,
  and callback and machine cleanup. Matching must land before final integration.

### Follow-up and callback integration evidence

- 06949c78 passed CI and matrix 51591869148. History had 437 tests passing and
  five ignored in the ordinary run. The SQL alias and deadline tests both ran.
  Live history_handoff 51591398221 passed all nine selections at b5535b3e,
  before the last two tests, formatting and notes.
- The callback preview c7b43f11 passed CI and matrix 51591479464, callback_multi
  51591483942, pause 51591550338 and reset 51591554907.
- wip/m6-after-matching at 372af26a merges Matching 96d0d3cd and M1 94be975f
  into that preview, without the separate 06949c78 follow-up. Focused checks
  passed for callback_handoff 51595137451, callback_retry 51595131604,
  callback_multi 51595116004, pause 51595121122 and reset 51595126496.

### Main verification of 20650370

Persistence run 51608614782 failed only the MySQL CreateWorkflow contention
coverage assertion at rust_suites_test.go:269. All 50 rounds had one winner
and accepted loser errors, but Go won all 50. The same main SHA passed on retry
159523182438 with Go 46 and Rust 4. M3's a0301250 independently showed 50/0
then 48/2 (jobs 159499007460 and 159514633659). M3 owns the separate harness
change 033d763f. Its ready barrier and common Go delay retain all assertions.
Do not infer equal latency from the win counts, since the Rust interop bridge
serializes requests and the staggered rounds deliberately offset start times.
### M6 integration after Matching

Commit 372af26a contains Matching 96d0d3cd, callbacks 94be975f and M6 751bb476.
CI and the full production matrix passed in Actions 51595111053. All five focused
runs passed on that exact merge: callback_handoff 51595137451, callback_retry
51595131604, callback_multi 51595116004, pause_handoff 51595121122 and
reset_handoff 51595126496. M1's subsequent 4717b8c8 only adds the parallel
suite timing note in chasm.md. The additional RPCs and search upsert command
stay on wip/m6-live-followup for separate integration.

### Reset version override membership

Go resetworkflow/api.go checks each operation against the base execution's normal
workflow queue before acquiring the current run or forking. History owns the decision.
Matching owns the queue's deployment data. ResetVersions uses the existing worker
versioning checker, including the GetTaskQueueUserData fallback for older Matching
hosts. The host cache stores positive and negative answers for at least one second
(history/fx.go). A v0.30 deployment bypasses membership, while a v0.31 pinned string,
a pinned override or a one-time target must be present. A missing version returns
FailedPrecondition. After persistence, potentially inactive versions receive the
best-effort reactivate-version signal with the same revision-based UUID as Go.

The reset_overrides scenario registers an activity-only build and a draining workflow
build through Matching. For both pinned and one-time overrides it checks the exact
rejection and unchanged current run, then the accepted update event and persisted
override after Go History takes over. It does not exercise delivery to a versioned
worker, the independent running-workflow options RPC, or inactive-version reactivation.

The reset_reactivation comparison adds a passive recipient at the deployment
workflow ID. After Go takeover it checks the signal name, identity, empty
payload and deterministic request IDs for pinned revision 17 and one-time
revision 18. Draining, duplicate and older revisions must add no signals.
M4 verified this fixture in 51649560571. A passive recipient cannot show
whether a deployment worker moves the version from INACTIVE to DRAINING.

### HistoryV2 stream receiver and takeover fixture

The receiver opens a remote Admin stream for each owned shard and enabled peer
with the same shard count. Client metadata identifies the receiving cluster
and server metadata identifies the sender. Go starts a new reader at the queue
end. Wait for a fresh acknowledgement from all four shards before starting a
workflow, including after changing frontends. The receiver advertises the next
task ID only after all events in the frame commit through passive transactions.
Tiered streams require both lane positions and advertise their minimum.

In namespace-smoke global_restore, receiver uses Go History on active and Rust
History on standby. receiver-reverse swaps those roles and tests failback from
version 2 to 11. Both use Go as the stream sender and disable transition history
for the event-based path. The Go control keeps default settings. Check local
reads with xdc-redirection disabled. A successful forwarded request alone does
not establish replication. Compare open histories before promotion and close the
same run on the new owner. The forward case also compares five completed events
and directly checks the standby History service's execution, next event ID,
status and version history.

Scope is contiguous HistoryV2 batches on the active version. Unsupported frames
stop the stream without acknowledging the failed batch. State-based replication,
new runs, reset bases, general branch reconciliation, partial overlaps, backfill,
isolated lanes and unequal shard counts remain open.
A blocked frame can delay later workflows on its shard. Namespace replication
still needs the Go Worker.

### Single-lane HistoryV2 sender

Receiver verification at df86b3b9 passed all six namespace-smoke cases in
51645226506. Both frontend stacks replicated a Go start to Rust before promotion
and terminated that same execution on the promoted Rust owner at versions 2
and 11 in the two physical directions.

For the outbound path, sender runs Rust History on active with Go History on
standby. sender-rust runs Rust History on both clusters. Both retain Go Workers
for namespace replication. Rust History now reads history.enableTransitionHistory
from namespace dynamic config. The event comparison opts out explicitly on both
clusters. The normal default is true and state-based tasks are unsupported.

The server reads committed replication queue tasks below the shard's exclusive
high read watermark. On first connection it starts at that watermark, like Go.
Reconnections use the peer's replication reader ID and saved inclusive minimum.
The sender checks task range and version against the current branch and every
event, forwarding original persisted blobs to preserve unknown fields.
GetReplicationStatus reports the largest notified replication ID and timestamp
with the immediate queue fallback before the first notification. The reader
scope stores the next ID, while status reports that ID minus one. Shard writes
are throttled, so repeated idle acknowledgements also update the checkpoint.
Unsupported task kinds stop delivery before advancing through the task.

The live comparisons check all four reader positions before the start and again
after exact history and mutable-state equality. The new owner must terminate the
original run after failover. The sender supports one lane and equal shard counts.
Tiered sending, administrative backfill, replication queue cleanup, state-based
tasks, reset branches, continue-as-new and activity-only sync remain unverified
or unsupported. A stream failure can block other workflows on the same shard.

Idle acknowledgement semantics from 51647345389: Go-to-Go and Rust-to-Go both
stored all five events and then timed out waiting for a new timestamp on every
shard. Go executable_task_tracker.go TrackTasks discards frames whose exclusive
watermark is equal to or below the previous one. An idle heartbeat therefore
does not refresh that timestamp. Require timestamps since stream establishment
on all four shards, snapshot each current maximum task ID and require every
acknowledgement to reach its target. After the write require an advancing shard
to acknowledge since the write began. The exact local history and mutable-state
checks remain independent of this queue progress check.

Actions 51648504180 at 5bcfd028 passed all eight global_restore jobs. Rust-to-Go
and Rust-to-Rust each passed twice, through Go and then Rust Frontends, alongside
the Go control. Both verified all four acknowledgement targets, exact local
five-event history, the completed execution and version history, and termination
of the original open run at version 2 after takeover. These sender cases used
history.enableTransitionHistory=false. No state-based parity is implied.

In 51655651827 the two Rust History services had already matched the stored
events and passed version-2 takeover. During failback the old History owner
correctly rejected a local signal and the new one returned NotFound, yet Go
Frontend still returned NamespaceNotActive for the next forwarded start.
Probe the same nonexistent run through the old Frontend with redirection enabled
and wait for the new owner's NotFound before issuing the start. Keep checking
the actual five events at the expected failover version.

### Immediate failback and higher-version branch recovery

Both attempts of 51663090849 stalled after failback, on shard 1 then shard 2.
Artifact review 51666017122 found the first conflicts before the Frontend
replacement. Immediate failback alone is timing-sensitive. The paired probe
51665945427 passed eight times per implementation. Waiting for the termination
to arrive before failback can mask a different execution's competing history.

In 51667069231 the reverse Go Frontend was paused for five seconds while
History remained available. All-Go converged in three trials. Rust stopped at
ack 1048666 on shard 1 (target 1048689) for 180 seconds. Both cells contained
the original termination but the unrelated workflow never arrived. Pinning
the competing workflow to shard 1 in 51668582122 identified the fork. Both
copies shared events 1–3 through WorkflowTaskStarted at version 2. Rust had
WorkflowTaskCompleted and WorkflowExecutionCompleted at version 2. Go emitted
WorkflowTaskFailed (FailoverCloseCommand) and WorkflowTaskScheduled at version
11. Go ndc/conflict_resolver.go rebuilds the higher-version branch.

The receiver now checks the common ancestor, the displaced suffix and the
stored prefix. It forks the existing tree at the first incoming node, rebuilds
from the shared events, retains the old version history, and applies the
winning events in a passive conditional conflict-resolution write. Reader
progress still waits for the write. This handles task outcomes and workflow
closes with no inputs to reapply. Conflicts with buffered events, signals,
updates or other reapplication needs, missing ancestors, reset bases and
state-based histories still stop the stream without advancing the reader.

The fork-go and fork-receiver jobs pin both sides at the started task before
suspending the reverse Frontend. They compare all pages of the winning history,
the original termination and unrelated same-shard work, check both reader
positions and read the retained five-event completion directly from PostgreSQL.
A fork may return an ancestor alone on the first page even for a short run.
The ordinary receiver case still fails back immediately without a drain barrier.

### HistoryV2 continue-as-new

Go merges the successor's first replication task into the predecessor's last
history task. The successor blob is a whole first history node, including the
initial workflow task when scheduled. The branch token fields on the task are
deprecated. Resolve the linked run by ID and read node 1 from its current branch.
The passive receiver validates both directions of the link, the first execution
ID, contiguous event IDs and version, then uses the same two-run current-row
update as active continuation. A replay of a committed close must never recreate
the new run or rewind current. ReplicateEventsV2 uses the same passive path.

The continue-* global_restore cases keep the stream and RPC tests separate.
They require exact histories, chain state, current lookup and acknowledgements
before replaying the close twice. Promotion terminates by workflow ID and reads
the successor by run ID. The original immediate failback and fork trials remain
separate. This covers ordinary same-version continuations with a stored
predecessor. Retry and cron successors, a continuation on a competing branch,
missing predecessor backfill, state-based replication and reset are still open.
The two-cluster tests keep Go namespace Workers and equal shard counts.

### HistoryV2 retry and cron successors

A failed or completed run stays Failed or Completed when followed by another
run. Go defaults history.ReplicationEnableUpdateWithNewTaskMerge to false
for retry and cron. In 51698530375 both Go-to-Rust directions stopped after
event 3 because the receiver expected a merged task. With separate tasks the
close persists its announced successor. The start verifies the closed run,
chain ID, forward and backward links and version, then advances current
conditionally on the predecessor run ID and last write version. With merging
enabled the envelope must carry the explicit matching successor ID and the
passive update installs both histories together. A delayed first workflow task
arrives in its own batch, so duplicate replay supplies only the initial node.

The continue-* (default) and merged-* comparisons use separate promoted namespaces for ordinary
continuation, retry, successful cron and failed cron. They verify the attempt,
initiator, input and carried failure or result, both histories, current run,
two duplicate deliveries and termination by workflow ID on the promoted owner.
A stale forwarded start can follow a successful signal probe. Only the typed
old-to-new NamespaceNotActive rejection for this namespace is retried, with
the original request ID and deadline. Timeout links have ID validation only.
State-based tasks, missing predecessors, resets and competing linked branches
remain outside this path.

### HistoryV2 reset replication

The sender includes BaseExecutionInfo on the reset suffix and later batches.
Do not merge these tasks into the base close as a continuation. The incoming
events start after a shared ancestor, not at event one. A running base must
first receive its replicated termination. The passive side then checks that
the closed base is still current, matches the version history through the
ancestor, and forks its local branch at the next event ID. The current-row
write compares the base ID and last write version.

Replay shares the active reset prefix reader, legacy namespace resolution and
task refresh. It uses the replication event time and restarts expiration tasks.
Apply the incoming suffix passively. Generating another reset failure or
reapplying inputs locally would duplicate events. Once the branch exists,
validate its base identity and use ordinary contiguous delivery and replay.

The reset-* global_restore cases run with event-based replication, equal shard
counts and Go namespace Workers. They compare both complete histories through
local reads with redirection disabled, check the standby's branch ancestry and
current run, and require stream acknowledgement before duplicate RPC delivery.
Promotion terminates the reset run by workflow ID and checks the result by run
ID. Require the termination to replicate back to the original owner before
planned failback. The independent immediate-failback cases remain unchanged.
Run 51705359720 exercised completed and running bases in the Go control,
both Go-to-Rust directions, Rust-to-Go and Rust-to-Rust. The expanded probe
also forks before workflow task start and checks that a later signal survives
two duplicate deliveries of the initial reset suffix.

In 51706528073 both Go-to-Rust receivers stopped before acknowledging a
synthetic task start. Go may send it in its own node. Validate the start,
persist it, then check the failure against the stored base before accepting
the next batch. The same checks apply when both arrive together.

Limits include an absent or non-current base, a close that has not arrived,
missing ancestor backfill, competing reset branches,
a bundled successor on the first reset batch, and state-based replication.
These paths must fail before acknowledgement. The fixture uses Go service
RPCs in the existing interoperability harness and adds no Rust SDK clients.

### Delayed HistoryV2 predecessors and missing batches

Go history_replicator.go returns Aborted with RetryReplicationFailure for an
unknown non-start run. branch_manager.go uses the last committed event as the
lower bound when only a prefix is present. Both endpoints are exclusive. A
direct ReplicateEventsV2 caller owns resend. The Rust stream instead reads
GetWorkflowExecutionRawHistoryV2 from the source after releasing the lease,
requires contiguous nodes of the expected version, persists each node, and
retries the blocked task before acknowledging the watermark.

A split successor arriving first can create current only if the pointer is
absent. For a late direct predecessor, check the current start's backward link,
same chain and version. Create and update that predecessor bypassing current,
using Zombie while open and checking the close's forward link. This is limited
to the directly linked, same-version predecessor and current history branch.
It does not resolve competing chains, reset bases, state-based tasks, missing
multi-hop ancestry or inputs needing reapplication.

The gap-* fixture uses an eval-only relay for the standby connection, hiding
event 3 of a retry predecessor. It requires an actual raw read for (2,4),
exact histories, acknowledgements, duplicate delivery and promoted takeover.
A separate direct RPC probe rekeys the captured pair, sends the successor
first, checks both retry bounds and replays the delayed predecessor twice.

### Integrating retry, cron and backfill with Nexus forwarding

The integration combines f54eea8d and 40764a2a, with cd1b3d89 as the common
base. Keep both the optional TLS gateway and the gap relay in restoreCluster.
The relay changes only the advertised gRPC route in gap cases. The eight
ordinary global_restore modes compare Go and Rust HTTP forwarding at both
failovers. The other fifteen cover forks, default and merged successors, and
dropped nodes. Keep the HTTP owner probe and the bounded typed retry of the
same forwarded start. Run the eight nexus_tls modes separately after plaintext
because namespace-smoke cancels an earlier run on the same non-main ref.

M2 owns replicated resets on a separate branch. During integration keep reset
base execution metadata distinct from the delayed predecessor path and keep
the reset exception to task pairing. Worker namespace replication is separate.

### HistoryV2 reset recovery after delayed delivery

The preceding reset limits describe the original fork-only implementation.
Go NDC requests the reset ID when the base is absent. The first fork node
requests the inherited prefix from zero, while a later suffix requests from
the common ancestor. Both bounds are exclusive. Only attach base metadata to
resent nodes after that ancestor. The first fork node may itself need the
inherited prefix. Require the original run ID and the exact version history
through the fork before binding a recovered prefix. Its tree can be independent
of the original run's tree.

For sibling forks, read the actual incumbent. Compare the incoming version
and last event task ID against its version and LastRunningClock, in that order.
A newer fork replaces a closed incumbent using its run ID and version for
the current-row comparison. A losing fork bypasses current. The direct fixture
checks two retry ranges, duplicate delayed predecessor and sibling delivery,
current selection and all four histories. The gap relay separately withholds
all predecessor tasks and checks the reset ID on the Admin request in addition
to the existing continuation repair.

Scope is same-version event replication. A newer reset that must suppress a
still-running current, advancing an already suppressed fork, missing ancestors
on another original run, state-based replication and cross-version raw reads
still require reconciliation. Do not acknowledge these as successful repairs.

### Multi-hop continuation ancestry

For A → B → C → D with D current, an A close must name B. Walking from D
through immutable starts finds that immediate child. Check every intermediate
run is completed and links forward to the run just visited. Require one
branch, a single failover version, the same chain ID and matching original
run IDs. Detect cycles and refuse absent or incomplete intermediates. If a
bridge is missing, redeliver after that run has arrived. There is no search
for missing ancestors on other clusters. Use bypass-current writes throughout
the delayed prefix. Validating only the last event version on replay can hide
a different start or close link, so check the IDs as well.

The four gap-* cases in Actions 51719951502 passed on 4298ca87. The direct
RPC comparison rekeys live workflow-task batches into four runs with ordered
task clocks and continue-as-new closes. It delivers D C B A, then B C A
again, verifying exact history on each run and current D. This is separate
from the live dropped-node stream probe. The Rust negative cases require
rejection of missing bridges and skipped successors. Further checks cover
a changed start replay and an absent intermediate backward link. These are
Rust safety assertions, not claims about Go rejection of malformed inputs.
Cross-version and competing ancestry, resets and state-based histories are
out of scope. M2's reset integration has a separate Late::Reset branch.

### Combined reset and continuation ancestry

The reset-only integration 59993a1e passed History 51723737325 and CI
51723734107. The combined path retains the direct reset exception when the
current run's inherited start and base metadata both identify the delayed
run. Never walk through a reset as a continuation bridge. For continuations
the returned child ID remains mandatory on close. Keep delayedAncestry in
the four gap jobs alongside both independent raw resend observations.

### Passive suppression of an open incumbent during reset replication

Go NDC WorkflowImpl.SuppressBy uses the incumbent's last write cluster.
For remote writes the losing run becomes Zombie with Running status, without
a termination event. Local writes require active termination. The experimental
suppression branch implements only the remote path. Recheck the strict task
clock ordering, failover version, remote ownership, chain ID, buffered events
and transition history under the incumbent lease. The existing passive
two-run write atomically updates the incumbent and installs the incoming
snapshot under the current-row and record version checks. It does not append
a continuation link or change the old history.

Actions 51740143142 on 2173c373 passed 28/28. The all-Go job 159948909552
and Rust receiver job 159948909337 both checked the explicit old run's
Zombie state, Running status, next event ID and exact history. One trial
delivers a newer sibling while its predecessor reset is open, then replays
the winning and losing siblings. Another forks an open base, delivers the
original close late and repeats it. Empty-run lookup must keep returning
the winner. These are direct History RPC comparisons on rekeyed source
events, separate from the stream gap checks.

Keep the local termination path, buffered or state-based incumbents,
cross-version suppression and advancing a suppressed sibling guarded.
A delayed close on the direct original base uses the independently verified
reset ancestry path. This experiment is separate from controller integration
7624b6ac, which retains the earlier rejection of an open incumbent.

Suppression CI 51740016367 passed all 154 Go/Rust comparisons and History
51740146314 passed. The separate controller merge passed CI 51740578072
with the same 154 comparisons, History 51740581906 and live 51740585875
with all 28 jobs. Neither head includes the other follow-up.

### Late HistoryV2 ownership after failback

A replication stream is shared by namespaces on the same shard. In Actions
51754890751, job 159996164173, the first namespace's standby termination
finished at 09:01:58.452 UTC. Version 11 was observed at 09:01:58.460.
The first standby-source rejections were at 09:01:58.564 and 09:01:58.626
on shards 4 and 3. The reset namespace only appeared at 09:02:00.666.
The warning on its own does not identify the blocked namespace.

Use global_restore=true and history_backfill=true in namespace-smoke.
The reverse relay holds the retry namespace's version 2 termination through
version 11, then starts the reset trial in another namespace on shard 1.
Catch-up controls wait for reverse writes before failback. On 2ec0b9dc
with evals only, 51761283736, and on 7624b6ac with evals only, 51762311885,
both immediate Rust receivers stalled. All four catch-up controls and
both immediate Go receivers passed on the suppression baseline. In main
job 160020152156, task 1048616 repeated while the last wire cursor stayed
at 1048611 and the persisted reader stayed at 1048598. Both original
histories were intact. The receiver had 2/3 and 6/7 events. The defect was
blocked delivery, with no observed acknowledgement past the missing writes.

Go NDC derives the source from the event version in replication_task.go.
For a delayed previous owner require both clusters in the namespace, a
matching cluster version mapping, a retained failover record, current local
ownership and a matching local branch prefix. Reject future or local-origin
writes, branch conflicts, missing prefixes, zombies, buffered and state-based
writes, bundled successors and reset metadata on the former-owner path.
The direct ReplicateEventsV2 passive namespace guard remains. This does not
implement arbitrary cross-version gap filling or conflicting-branch recovery.

The restart fixtures inject wrong-owner version 11 and future version 12
before releasing the real version 2 event. Drop the first valid ack after
commit, check the source history and persisted reader, restart receiving
History and require the same task ID and exact histories again. Shard
metadata persistence is throttled, so the durable cursor can trail the wire
ack. In 51763654644 both sender variants passed with IDs 1048600 and
1048643. Never advance a checkpoint to skip an unresolved earlier task.

### Active signal reapplication

The standby sibling probe at 6a81c19f used a synthetic workflow ID absent on the active cluster. Go returned NotFound before filtering same-cluster events. The active History ReapplyEvents receiver must load the current run by workflow ID, using the supplied run only for the in-memory (run, event ID, version) duplicate key. Go loses that set on cache eviction. A remote signal on a closed workflow can fork a reset, but a run without a workflow task stays closed. Non-signal remote batches remain guarded in Rust. This does not implement passive stale-branch dispatch or state-based replication.

Run namespace-smoke with global_restore and history_backfill enabled. The gap cases call the active Admin endpoint with a distinct source run, local and remote versions, duplicate delivery, an absent workflow, a terminated workflow and a terminated delayed start. Rust also checks rejection of a mixed signal/cancellation batch before mutation.

### Passive signal dispatch for suppressed resets

Branch wip/m6-passive-reapply, runtime and eval head cfdc898f, extends 5b651828. Actions 51761408439 passed all four gap pairings. Each logged two Admin calls and one active signal. Run namespace-smoke.yml with global_restore=true and history_backfill=true.

The live probe forks a losing sibling from a real version-1 reset. The winning reset is terminated at version 2, then ownership returns at version 11. The relay isolates a fresh active execution under that workflow ID so its start cannot overwrite the passive fixture. A direct History ReplicateEventsV2 call delivers the delayed version-2 signal to the suppressed sibling. The real passive service invokes the active Admin ReapplyEvents endpoint. The relay returns InvalidArgument after the first successful remote commit to expose the lost response without automatic transport retries. The failed delivery leaves both passive histories unchanged. Redelivery advances only the zombie, while the active cached run deduplicates the source event. A third delivery issues no RPC. This is a controlled delivery test, not a network outage or cache eviction test.

Only signal-only extensions of an existing losing reset are supported. The history prefix must match, and historical versions must appear in the namespace failover history with matching reset metadata. Winning clocks, mixed batches, buffered or transition-history states and unrelated chains remain guarded. This does not add general historical replication, automatic promotion of suppressed siblings, or durable cross-eviction deduplication. Namespace ownership checks still precede event handling. M2 owns reverse ownership recovery separately.

### Signal recovery with the failback receiver

The 5805c36a and e27ea0e0 integration keeps stream origin checks separate from direct ReplicateEventsV2 delivery. A passive cluster can receive a direct signal redrive for its own recorded former epoch only on an existing suppressed reset with matching base and prefix. The stream never receives that exception. The live Rust receiver probes wrong-origin and future versions and mixed batches before the lost-response retry.

Use namespace-smoke.yml with global_restore=true for all 28 cases including the four signal pairings. With history_backfill=true the ten reverse-stream controls run in isolation, including immediate failback, catch-up and restart. Use separate refs at the same commit for concurrent runs because the workflow cancels older runs on one ref. The reverse relay reserves the first gap task ID for its restart assertion, so it must not see the extra signal fixture.

### Persisted reader before fault injection

The isolated restart trial needs an existing persisted reader before it
withholds a wire acknowledgement. In job 160030538425 the shard 1 wire
cursor reached 1048592, but GetShard had no reader yet when the relay
held the ack for task 1048596. Wait for the reader before initiating the
first failover. This keeps the default shard flush intervals and leaves the
post-commit cursor, restart, duplicate and exact history checks intact.

The combined ca4049ee case also hit this precondition in job 160039214142 after rejecting versions 11 and 12 on task 1048625. The follow-up integrates a3d2ff8d and keeps the cursor and exact replay assertions unchanged.

### Read-only replay and signal recovery

On 56d4ecbc, Actions 51774690504 job 160060029268 (artifact 17846345079) persisted reader 1048576, rejected versions 11 and 12, then applied and replayed task 1048612. Both histories matched before and after restart. The subsequent forward reset timed out with missing history. The run was retained without retry.

The bd19278b integration routes earlier events from the current owner through verify_replay, including direct RPCs. It checks persisted bytes and cannot write. Only direct former-local signals on the passive side can enter the suppressed-reset path. The focused restart case injects a previous-epoch delivery before the reset and checks rejection of changed payloads. The full live matrix separately verifies the lost signal reply.

### Passive sibling advancement and reactivation

Based on 5af354db and Go 6f1263af, `service/history/ndc/workflow.go`
orders runs by last write version first, then by last running task ID. A tie
retains the incumbent. A winning remote run needs task refresh after revival.
Use a passive conflict-resolution write for the existing winner and incumbent,
not the insertion path for a new fork. A loser updates only its own record.

The reset-closed fixture compares task offsets -1, 0 and +1 at one version,
then uses a real 1 → 2 → 11 failover to oppose version and task order.
It rechecks explicit histories and empty-run lookup before and after restart.
Go restarts its cohosted peer process and Rust restarts History alone.
Only one contiguous workflow-task start on matching passive reset branches
is eligible. A former epoch may only extend a suppressed loser below a newer
incumbent from that same peer. Signal reapplication, local termination,
buffered histories, transitions, branch divergence and bundled successors
remain outside this path. No sender checkpoints or endpoint changes.

### Combining passive reset starts with signal recovery

The f85859c6 receiver, f0397d55 sibling clock and afa80308 signal recovery
share the passive HistoryV2 entry point. Keep the local-origin exception
restricted to direct signal redrive. A contiguous reset task start from a
remote owner uses the sibling clock path, including its exact duplicate
proof. Other suppressed batches go through the signal-only validator before
any Admin RPC. Ordinary former-owner roots still require complete identity,
a single version history item and no conflicting current run.

Run `global_restore` on three distinct refs of the same commit because the
workflow concurrency group uses the ref. Default reset jobs cover the
sibling restart and gap jobs cover lost signal responses. `history_backfill`
checks restart and cursor safety. `former_prefix` checks absent and known
prefixes through failback. Neither signal redrive nor sibling promotion may
consume a task meant for the delayed-root recovery path.

#### Integrated evidence for e3085c9e

All times below are UTC on 2026-12-25. History 51802869162 and all 46
live jobs passed on attempt 1. The tested head includes f85859c6, f0397d55
and afa80308. Results are on a separate notes branch to preserve that head.

* In 51802873418 (28/28), reset-go 160149918909 at 15:07:20 and
  reset-sender-rust 160149918912 at 15:07:25 both confirmed exact current
  and sibling histories after restart. The version 11 task with a lower ID
  won and the delayed version 1 task with a higher ID stayed suppressed.
  Signal jobs 160149919050, 160149918980, 160149919132 and 160149919008
  matched across Go, both mixed directions and Rust. Losing the committed
  response, retrying and duplicating produced two Admin RPCs and one active
  signal. The Rust controls also reject unsupported mixed batches.
* In 51802876958 (10/10), job 160149930399 rejected the changed payload at
  15:03:53 and replayed epoch 1 task 1048635 before reset task 2097180.
  With acknowledgments withheld, the persisted cursor remained 1048576 and
  the two histories matched all 3 and 7 source events at 15:04:01.
* In 51802880369 (8/8), job 160149941419 delayed root task 1048589 and
  marker 1048602. At 14:58:59 both persisted and wire cursors reached
  1048604 and both three-event histories matched. This checks an absent
  receiver prefix with a complete root. A sender without a durable reader
  is a different failure mode and remains outside this comparison.
* Expanded CI 51802865789 passed on attempt 1. Job 160154161566 logged
  330 successful comparison rows across 15 Rust configurations against 22
  Go controls, including the isolated Worker comparisons.
