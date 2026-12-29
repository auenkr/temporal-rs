# Matching service (M4)

Port of `go/service/matching` to `rust/crates/temporal-matching`. Module names follow the Go files.
Section "Status" at the end says what exists; everything before it is the design.

## There is no classic matcher at this commit

Older Temporal servers choose between a classic, a priority and a fairness backlog. The pinned commit
(server 1.34.0) has removed the classic one. `newPhysicalTaskQueueManager` has two paths, both with
the priority matcher (`pri_matcher.go`, `matcher_data.go`):

| `matching.enableFairness` | Backlog manager | Table |
|---|---|---|
| off, or the partition is sticky or a worker-commands queue | `priBacklogManagerImpl` | `tasks`, `task_queues` |
| on (resolved per partition by gradual change) | `fairBacklogManagerImpl` | `tasks_v2`, `task_queues_v2` |

A change of the setting unloads the partition; the next load picks the other path. The new manager
then also runs the other one in draining mode (`other_has_tasks` in the metadata) until its table is
empty. Draining tasks get an effective priority ahead of every active task, so migration finishes.

## Structure

```
engine                  partitions by key; load, unload, membership, RPC logic
  partition manager     one per (namespace, task queue, type, partition or sticky name)
    user data manager   versioning data, config, ephemeral data (long poll to the parent)
    rate limit manager  effective dispatch rate, per-key rates
    scale manager       root only: decides the number of partitions
    physical queue      default queue, plus one per version set, build ID or deployment version
      matcher           pollers and tasks waiting in memory
      backlog manager   one task writer, one task reader per subqueue (= priority), database state
```

### Load and unload

- A partition is loaded by the first poll, add, query or explicit load. Matching does not check
  ownership on load: the routing client of the caller decides. Two hosts can therefore believe they
  own a queue; the range ID (below) is what makes this safe.
- Initialization order: user data ready, then the default physical queue, then (root) force-load of
  the child partitions, so that their backlog can be forwarded to the poller that woke the root.
- Unload causes: idle, membership (only after `matching.membershipUnloadDelay`, and only if the owner
  is still another host), conflict (range ID lost), init error, config change, namespace state change,
  shutdown, force. The default queue going idle unloads the whole partition; a versioned queue only
  unloads itself, and tasks from other queues waiting in its matcher are sent back for reprocessing.
- Stop order in a physical queue: backlog manager (final metadata write), draining manager, matcher,
  liveness, context cancellation.

### Sync match and backlog

`AddTask` picks a spool queue and a sync-match queue from the version directive. If the namespace is
active it tries a sync match first. A forwarded task has no spool queue: failure returns
`RemoteSyncMatchFailed` and the child keeps the task. Otherwise the task is written to the spool queue
and the RPC returns after the write is durable. Unpinned versioned tasks are spooled in the default
queue and routed to a version when they are read, so a later version change still applies.

The matcher orders tasks by effective priority, fair level, then insertion. Forwarding tasks to the
parent and polls to the parent are themselves pollers and tasks in the matcher with the worst
priority, so local matches win. Pollers wait `matching.maxWaitForPollerBeforeFwd` before a
non-negligible backlog is forwarded.

### Priority path

- Task IDs come from the block of the range ID: `[(range-1)*size+1, range*size]`. Taking a new block
  is a conditional write that increments the range ID.
- One subqueue per priority key, allocated when first used. Subqueue 0 is the pre-subqueue data, and
  `ack_level`/`approximate_backlog_count` at the top level of `TaskQueueInfo` repeat its values for
  old readers.
- The reader loads `(read level, max read level]` in ID windows of one range. Fresh writes go to the
  matcher directly when the reader was at the end and has room.

### Fairness path

- Rows are ordered by `(pass, id)`. The pass comes from a counter per fairness key (stride 1000 divided
  by weight, base = ack level pass). Counters are process-local: a hash map, then a count-min sketch.
  Only the top keys are persisted, in `top_k_fairness_counts`.
- New tasks may sort before tasks already loaded. The reader keeps the lowest `batch size` tasks in
  memory, evicts the rest, and remembers up to 256 acks above the read level.
- The ack level is pinned during a write, so tasks written just above it cannot be deleted.
- Deletes are conditional on the range ID, because the new owner may assign lower passes than ours.

### Forwarding

The partition tree has degree `matching.forwarderMaxChildrenPerNode`. Only the unversioned routing of
normal partitions forwards. A task forward carries the origin, source, creation time and dispatch
version. A poll forward carries the original poller ID, so a cancellation reaches the parent.
Responses carry gRPC trailers: partition counts (`pcnt-bin`) and limiter hints (`fchints-bin`).

### User data

The workflow root partition owns the row in `task_queue_user_data` and is the only writer. Other
partitions long-poll their parent; roots of other types poll the workflow root; sticky queues poll a
partition chosen by hash. The owner rereads the row periodically. A newer row replaces its copy, an
older one unloads the partition. Updates are conditional on the version. Between clusters the copy
with the greater hybrid logical clock wins, with optional per-revision merging of deployments.

Ephemeral data (backlog priorities per version, partition scale) uses the same long poll and is never
persisted.

### Versioning

Version sets (v1), assignment and redirect rules (v2) and worker deployments (v3) all still exist.
Deployments are checked first. A sticky partition cannot redirect: it answers
`StickyWorkerUnavailable`, and history sends the task to the normal queue.

### Rate limits and partition scaling

Dispatch rate = min(system rate, API rate or else worker rate), divided by the number of read
partitions. The limiter is GCRA with a burst of one second; per-fairness-key limits delay only the
tasks of that key. The scale manager runs on the root. It writes a new target to the queue metadata
before announcing it. A partition above the target is read until it reports, for the same scale
version, that every backlog is drained.

### Flow control

`fc::Readiness` caches the state of up to 3 limiters per task: local rate limits, and concurrency
limits whose slots a CHASM service hands out. A `Tx` takes a task through check, reserve and commit;
dropping it rolls back. Callbacks caused by a check, a rollback or a cancellation run in their own
tokio task, so the matcher may call flow control while it holds its lock.

### Queries and Nexus

Neither is persisted. The caller waits until a poller takes the task and responds through the node
that holds the caller; the task token names that partition. A query without a recent poller fails
early with `FailedPrecondition`.

## Invariants against lost tasks

A task is lost if it is deleted, or skipped by the ack level, before history knows it was started or
no longer needs it. Tests must cover each rule.

1. An add is acknowledged only after a sync match was accepted by history or the row is durable.
2. Every write is conditional on the range ID in memory. A failed condition stops the queue
   immediately, and no final metadata write happens.
3. The ack level never passes a task without a final result. Transient errors return the task to the
   matcher; other errors rewrite it with a new ID before the old one is acked; if that also fails, the
   queue unloads without advancing the ack level.
4. The read level never passes an ID that may still be written. The maximum read level rises after the
   write finishes, including after a failure, because its outcome may be unknown. A reader adds fresh
   tasks directly only if its read level equals the maximum before that write.
5. After a write with an unknown outcome a fair reader no longer trusts that it is at the end, and
   reads again.
6. Rows are deleted only at or below the ack level. In the fairness path also only with our range ID,
   and not beyond a level pinned by a write.
7. The new owner starts from the persisted ack level. That level may lag, so tasks can be delivered
   twice; history rejects the second start.
8. A metadata change made while a metadata write is running stays marked as unwritten.
9. A table is considered drained only when it was read to the end and nothing is outstanding.
10. A task taken by a poller is either finished or returned, even if the RPC is dropped (see below).

## Concurrency in Rust

Decisions that differ from Go:

- **RPC work is not cancelled by dropping a future.** tonic drops the handler when the client
  disconnects, at any `.await`. In Go the function continues and sees a cancelled context. The handler
  therefore spawns the engine call as its own task and cancels a token when it is dropped. The engine
  observes the token only where Go observes its context. Without this a disconnect between "matched"
  and "recorded as started" would drop a task that nobody finishes.
- **A matched task must be finished.** A poller receives a guard that owns the task, its flow control
  transaction and its one finish slot. Dropping an unfinished guard reports an internal error to the
  reader, which returns the task to the matcher. This is a safety net; normal paths finish explicitly.
  The guard cannot be the task itself, because the reader keeps a reference to that.
- **Matcher: one `std::sync::Mutex`, never held across `.await`.** Each waiting poller or task has a
  oneshot channel. Matching needs a consistent view of all pollers, tasks, the rate limiter and the
  clock, so an actor would only add a queue in front of the same serial section. On cancellation the
  waiter takes the lock: if it is still queued it is removed, otherwise it takes the result already
  sent.
- **Ordering uses an insertion number**, where Go falls back to comparing pointers.
- **The writer is an actor.** One task owns the ID block and the pass counters, and receives a bounded
  channel. A full channel returns `ResourceExhausted`, as in Go.
- **Database state is split in two.** Go holds one mutex during I/O, so acking a task waits for the
  database. Here an async mutex serialises conditional writes, and a short sync mutex protects the
  values in memory. Two consequences: metadata has a change number, and a write marks only the number
  it copied as written (invariant 8); a backlog count reset keeps the tasks of a write in progress.
- **No task is `Ok(None)`**, where Go returns `errNoTasks`. Response trailers with limiter hints are
  fields of the result (`Added`, `Offered`), because there is no context to collect them in.
- **Forwarders and the validator look at the stop token between tasks and inside of calls**, never
  while they own a matched task that is not finished.
- **`match_poller_immediately` never hands out a poll forwarder's call.** Go leaves the poller in a
  state where that could corrupt its list.
- **The validator tells tasks apart by address**, as Go does, and keeps them alive while it does so.
- **Lock order:** subqueue list, reader, matcher or database values. Callbacks into the partition
  manager run without a reader lock.
- **Background work belongs to a `CancellationToken` and a `TaskTracker`** per physical queue, so stop
  can wait for them.
- User data, scale state and config snapshots are published with `tokio::sync::watch`.

- **Integers wrap as in Go** where a value comes from the database, another node or a user. Plain
  arithmetic would panic in debug builds. A float that does not fit an integer becomes the minimum,
  as in Go on amd64; a limiter interval that is too long is therefore "no tokens at all".

## Interop notes

- Persisted names: root of the default queue is the plain name. Others are `/_sys/<name>/<partition>`,
  with a version set as `<set>:<partition>`, or a build ID or deployment as `<encoded>#<partition>`.
- An unset `subqueues` list means a queue from before subqueues: take the ack level and count from the
  top level.
- prost drops unknown fields. `TaskInfo` rewritten by a Rust node loses fields added by a newer Go
  server, see [protobuf.md](protobuf.md).
- Hash seeds of the fairness counters and the pass dither are random per process in Go. They do not
  need to agree.

- `tests/reference.rs` compares queue names, build ID hashes, ramps, `compact8`, weights, fair levels,
  limiters and bit sets with the Go package over random inputs. `reference/generate.sh` overlays a
  test file on the Go package, which gives access to its unexported functions. Add stored values and
  routing decisions there. The "Matching" workflow runs it.

## Shared crates

Matching uses `temporal_common` for errors (`crate::error::Error` is its `ServiceError`), clocks,
timers and hybrid clocks. `crate::hlc` only adds the comparisons for clocks that may be missing.

Two shared packages were ported with matching because it needs them first:

- `temporal-streambatcher` (`common/streambatcher`): `Batcher` and `KeyedBatcher`. Dropping the
  future of `add` abandons the wait, as canceling the context does in Go.
- `temporal-worker-versioning` (`common/worker_versioning`).

`temporal-namespace` has everything matching needs. `GetNamespaceName(id)` is `by_id(id)?.name()`,
and `DisableReadthrough` is `cached`, which must stay synchronous because the engine calls it under
its partition lock. The registry must update its cache before it runs callbacks.

Requests carry the caller name and type in the task-local of `temporal_common::headers::scope`.
Background work in matching sets its own caller, as Go does. A task-local does not cross
`tokio::spawn`; use `scope::spawn` for work on behalf of the same request.

`compact8` (`common/number`) stays here until another crate needs it.

## Status

Done, with the Go tests ported: queue names and keys, fairness levels and counters, task tracking
and ack levels, backlog age, version sets and rules, user data merging, poller history, liveness,
rate limits, partition scaling decisions, flow control, the matcher with its forwarder, the task
validator.

The engine, routing, queries, Nexus dispatch and all RPC handlers are ported too. What is still missing
is under [Missing compared with Go](#missing-compared-with-go).

## Physical queue and partition statistics

The default ack sync period is one minute. Empty draining queues finish on the sync tick.
Use a short explicit interval in the five-second drain test. Poller scaling defaults to V2
(task latency and sync matches), so tests supplying backlog age and dispatch rates must select V1.

For DescribeTaskQueuePartition, call stats::adjusted_stats before aggregate_stats. Go rounds
both shares up separately per priority and retains the oldest age for each nonempty share.
A ramp to unversioned leaves its share on the default queue. The Matching reference job overlays
evals/testdata/matching/stats_test.go on Go to compare 2,000 splits including exact rate bits.
PartitionStats::capture takes one default queue snapshot per describe request. Pass it to
PhysicalQueue::describe for each loaded version. Queue selection and RPC wiring remain open.

## Matching service wiring

The server factory in temporal-server/src/services/matching.rs accepts the generated matching
and history service traits implemented by temporal-client. Supply the shared routed clients from
the process bean and the worker deployment client. The caller retains ownership of their shutdown.
MatchingRpc handles forwarding, scaling and user data. HistoryRpc validates tasks and unbinds
sessions. Forward the caller headers, bound the call by the remaining deadline, and read limiter
hints from metadata on errors as well as successful responses.

ListTaskQueuePartitions resolves each RPC name directly through matching membership using the
configured write count per task type. GetBuildIdTaskQueueMapping reads the classic task manager.
The startup integration test mounts these RPCs on the real internode listener. Keep the CLI
implementation list unchanged until the partition engine and task dispatch
are available. All other inbound matching methods still return UNIMPLEMENTED.

After contention, outstanding() excludes redeliveries from an owner that finished a task but
lost its lease before writing the ack. The approximate count can also hit zero before all
readers reach the end. In Matching run 51503781911 PostgreSQL returned 50 such tasks on the
next lease. Use the final owner's draining signal, then check the count and reopen with both
implementations to verify that neither receives tasks.

The draining signal does not hide lost tasks: the test first waits until every task that was written
has been delivered, and only then for the signal. Repeats are expected only when an owner is replaced
before its acks are persisted. So the test fails if one owner delivers a task twice, or if a task is
repeated while draining.

## Shared clients and registration

Use Shared.matching() for the raw matching client and Shared.clients.history() with the history
retry policy. Shared owns shutdown. The server factory accepts the visibility manager used for
new deployment counts. Incomplete updates must reuse the original ExecuteMultiOperation request
so a retry on another partition cannot start a second logical update. The Go worker runs the
deployment workflow. Go's functional tests (deployment and versioning) register against it with
Matching in Rust and History in Go; registration against a Rust History is not tested yet. Do not use the earlier worker/m4-registration candidate with the unrelated CHASM tree.

## Matching transport

Go client/clientfactory.go resolves a matching partition with LookupN and passes the host
address to CreateMatchingGRPCConnection. This direct dial differs from the frontend SDK
membership target with an empty endpoint. Use the common transport fix tracked by M5 for
empty authorities. Matching accepts gzip on the server and the startup test sends compressed
metadata requests. A real Go caller against the Rust listener still needs a swap evaluation.

## Activity starts

HistoryRpc::record_activity_task_started maps task data, dispatch revision, limiter refs and poll
identity to history. Generate the request ID once before invoking the retrying history client.
Use a one-second cap for sync match and ten seconds for backlog tasks, bounded by the poll.
The routed history client selects the workflow shard or decodes the CHASM component reference.
client::activity::poll_response returns the Go token format, including the attempt stamp only on
component tasks and a non-nil schedule-to-close timeout for older scheduled events. The reference
job compares 2,000 encoded responses with Go's real matching builder. The inbound add and poll
RPCs still need a partition manager and completion handling before a Rust matching swap.
## Partition ownership

PartitionEngine keeps one manager per PartitionKey. Resolve a miss before locking and reread the
cached namespace under the lock. A delayed callback must compare manager identity before removal.
Count a single-session sticky partition once per namespace, using integer division of the global
cap by at least one member. Failed builds and failed initialization must free admission. The
manager's start method only signals background tasks and must not reenter the map. Recheck the
route after propagation delay and retain ownership on lookup failure. A concrete partition manager,
membership scheduling and RPC dispatch still need to use this registry.

After deployment routing, apply build_id_route for legacy task directives. Compatibility sets
spool on the default queue. A build ID redirect changes only the dispatch queue. Forwarded
requests take the source partition's destination and cannot spool again.

### Production task dispatch candidate

On worker/m4-production (fde652f plus the shared client and partition work), the
Matching process uses Shared.matching() and Shared.clients.history(). The Go
cluster checks temporal.api.workflowservice.v1.MatchingService for health.
Register that alias as well as the actual server service name. The manual Evals
selection matching_tasks compares workflow_complete and workflow_activity
with fresh Go peers. The default remains all scenarios.

The initial scope is unversioned workflow and activity queues. Session and
versioned dispatch, deployment visibility counts, remote concurrency slots,
autoscaling, query and Nexus still need integration. Treat this as a candidate
until the Go-peer runs return evidence.

### Routing follow-up

worker/m4-routing builds the visibility manager with the namespace registry,
cluster search attributes, and configured primary/secondary stores as in M5.
Use the worker deployment registration adapter for counts. Physical queues
keep V2 redirects on the source build's backlog and unpinned deployment work
on the default backlog. Re-read routing data when dispatching persisted work.
The registration workflow still needs the relevant History and worker RPCs.

### Query and Nexus dispatch

worker/m4-query keeps pending responses under namespace plus task UUID and
removes them when either RPC finishes or is cancelled. Query polls fetch
mutable state and omit replay history only for a matching sticky queue.
Nexus task dispatch reserves the Go return buffer and sends both timeout
header spellings to workers. This does not implement Nexus endpoint CRUD.

The isolated transport probe passed on 0249fbd in Actions 51510073698,
job 159202978807. Matching accepted grpc-go identity and gzip. The shared
M5 transport accepted ordinary and empty membership authorities and rejected
malformed, duplicate, ambiguous host and non-gRPC requests. Keep it isolated
from Matching while real RPCs pass on the stock production transport.

## Missing compared with Go

Compared with `handler.go`, `config.go`, `fx.go` and the goroutines of `go/service/matching`, on
`wip/m4-ownership`. Keep this list current.

RPCs: every RPC has a Rust handler, and none returns UNIMPLEMENTED for a part of its requests.

Dynamic config that has no effect:

- `matching.throttledLogRPS`: Rust has no throttled logger.
- Wide events, which need an OTEL logger: `matching.enableWorkerConfigEvents`,
  `matching.enableWorkerMetricsEvents`, `matching.workerMetricsEventInterval`,
  `system.taskQueueUserDataReplicationEvents`.

These have no effect in Go's Matching either: `matching.maxTaskQueuesInDeployment` and
`system.enableDeployments` are loaded but not used, `matching.fairnessKeyRateLimitCacheSize` is only the
size of a cache that nothing but tests reads, and `system.visibilityDisableOrderByClause` and
`system.visibilityEnableManualPagination` only change list queries on Elasticsearch, while Matching only
counts.

Task hooks (`hooks.rs`) are never called. The Go server has no implementation of them either, except in
tests, and `matching.workerControllerNoPollerHookWindow` is only for them.

Background jobs: all are ported. The latest are the scale manager (`scaling.rs`), and
`emitLogicalBacklogMetrics`, `updateEphemeralData` and `ephemeralDataChanged` (`partition_jobs.rs`).

## Sessions

`sessions.rs` connects the session parts of the matcher and the backlog with the engine.

- A task with a session directive loads the sticky queue of its worker also if nobody polls it. The worker
  of several sessions counts as gone if it has not polled for 10 s and DescribeWorker does not find it. An
  exclusive worker is never checked, but a workflow task makes sure that the queue is assigned to the
  workflow.
- DrainSessionWorkerQueue answers at once. Until the drain ends, new tasks get StickyWorkerUnavailable.
- On a sticky queue whose user data is older than the task, the task stays on its version (`route` in
  `partition_routing.rs`).

## Errors while a task is added

If a poller gets a new task but history cannot start it, only BusyWorkflow and a flow control limit put the
task into the backlog. After any other error the caller gets that error, and History adds the task again.
Rust used to store the task in these cases too, so there could be two. In a passive namespace, tasks are
stored without trying pollers.

## Settings that change while a partition is loaded

Like Go, a loaded partition subscribes to the two admin dispatch rates and the number of read partitions
(`RateLimits::follow`) and to `matching.enableFairness` (`Manager::follow_settings`). When its fairness
changes, it is unloaded, so that the next load uses the other tables and drains the old ones. Rust used to
read these values only when it loaded the partition. Go's functional tests found it
(`TestFairnessSuite/TestMigration_*`).

## Found by Go's functional tests

Differences from Go that no unit test, reference case or eval had shown:

- Poller IDs are not unique. The sticky poll of a single-session worker is forwarded to the normal queue
  with its poller ID, so one host can have two polls with the same ID. Go's map then keeps the later one.
  Rust refused the second as a duplicate, so no single-session worker could be acquired.
  [Direct poll comparisons](matching-polls.md) distinguish the two indexes: poller ID cancellation
  targets the latest registration, while a worker shutdown cancels every outstanding poll of that worker.
- A Nexus task is routed with the directive `UseAssignmentRules`. Without a directive it only reached
  unversioned workers.
- A task in the backlog of a build ID (assignment rules) is assigned to that build ID, whatever its stored
  directive says (`info_in_backlog`). Otherwise it is assigned again and may go to a newer build.
- A pinned activity can wait in the unversioned backlog because no worker of its version had polled for
  activities. Once one has, the task moves to the backlog of the version (`Manager::add_spooled_task`).
- Queries of workflows pinned to a drained version without pollers fail at once on the root partition
  (`check_query_answerable`).
- A partition that is loaded again right after it was unloaded (`ForceUnloadTaskQueuePartition`, a changed
  setting) must see the last state of its predecessor. Rust saves it in the background, after the partition
  has left the map, so the new one could take the lease first. Then the last write failed, finished tasks
  came back, and the count of the backlog was too high or 0. Each backlog now holds a `LeaseTurn` of its
  node from before it takes the lease until its last write (`lease_turns.rs`).

## Requests end with their client

tonic drops the future of a handler when the client goes away, but nothing tells jobs that act for the
request, unlike Go, where the context of the request is canceled. After a Frontend stopped, a poll that had
been forwarded to the root stayed there until its deadline and swallowed the next task: the workflow only
went on after the workflow task timeout of 10 s. `restart_history` in the evals took 15.4 s instead of 5.4 s
in about half of the runs, right after `restart_frontend`. `Incoming` in `handler.rs` now cancels the
`CallContext` when the handler ends or is dropped. Other services need the same for work they spawn.

## The way of requests to the handler

`temporal_rpc::inbound` does what Go's unary interceptors do for History and Matching, in the same
order: panics and long messages, request metrics and error logs, the rate limit of the namespace, the
rate limit of the host, and one retry of the handler. A service only gives its rates, priorities, polls
and retry policy (`Rules`). `temporal-matching/src/inbound.rs` wraps the handler with it, and a test
compares its list of methods with the service definition. `BaggageLayer` adds the trailers around it.

- Every attempt gets the time that is left in `grpc-timeout`, because handlers count from when they are
  called.
- Go also counts health checks as requests of the service. Rust answers them before this layer.
- If the caller gives up, only the latency is recorded, because the handler is dropped. Go often also
  counts an error.

## Partition counts and trailers

`scaling.rs` connects a partition with `scale_manager.rs` and `partition_counts.rs`. Normal partitions
reject requests of clients that are too far off about the number of partitions (adds, queries, Nexus
requests and eager grants as writes, polls as reads). All partitions send the numbers in the trailer
`pcnt-bin` when the request ends, also after an error and without scaling, where zeros tell clients to
use their dynamic config.

Tonic sends the metadata of a successful response as headers. Go reads trailers only, so
`Response::metadata_mut` does not work for them. Use `temporal_common::baggage::set_trailer`, which
`BaggageLayer` sends in the real trailers. Until this was fixed, Go partitions never saw the limiter
hints (`fchints-bin`) of a Rust parent.

## Child partitions load with their root

A task in the backlog of a child partition is only delivered while that partition is loaded, and a poll
loads only the partition it goes to. So a root partition sends ForceLoadTaskQueuePartition to all its
children once it is loaded (`force_load.rs`, `ForceLoadAllChildPartitions` in Go). The first production
version of Rust Matching (99bba969) did not. After a restart of Matching with 45 tasks on 30 queues, not
all workflows were complete after about five minutes (run 51539907736); with Go Matching all were. With
the fix, Rust passed the same test three times (run 51543347636).
The eval `restart_matching_with_backlog` covers this: one task on each of 24 queues, a restart of
Matching, and all workflows must complete within 45 s, less than a poll waits at a wrong partition.

The eval `lose_frontend_while_polling` covers polls whose client is gone: it kills the Frontend while
12 workflow and 12 activity polls wait, some of them forwarded to the root partition. Afterwards a single
live poller has to get each task within 5 s, for both task types. A lost poller would keep a task until
its timeout of 20 s.

## Requests wait for a user data write

Go holds the lock of the user data during a write, which takes about 100 ms. So a task, a query or a fetch
by another partition that comes meanwhile waits and sees the new data. Rust answered with the old data at
first, so a task that was added right after `SetWorkerDeploymentCurrentVersion` had returned did not know
the new current version. Go's functional tests `TestPinnedCaN_*` failed by that ("expected
targetWorkerDeploymentVersionChanged=true"). Requests now read with `UserDataManager::latest_user_data`,
which waits for the write; use `user_data` only in background jobs and callbacks.

## Rows of completed tasks that stay

Go and Rust leave rows of completed tasks in `tasks`, so a test must not expect an empty table. A reader
deletes rows only when a task completes, and only if the ack level has moved by
`matching.maxTaskDeleteBatchSize` (100) or the last deletion was more than `matching.taskDeleteInterval`
(15 s) ago (`shouldGCLocked` in `pri_task_reader.go`, `maybe_delete` in `fifo_reader.rs`). These thresholds
are evaluated on task completion. Normal idle unload and reload alone provide no deletion deadline.
Once the acknowledgement is durable, the next reader starts above it even if the row remains.
A later backlog completion can trigger deletion. Expiry scanning and migration draining have
separate conditions. See [passive cleanup bounds](history-child-cleanup-bounds.md).

Measured on `wip/m4-drain` in run 51543347636, 75 s after the workers had started: Go Matching left rows
on 10 of 90 queues and Rust Matching on 19 of 90. All of them were at or below the stored ack level. Why
Rust leaves more is not explained; one run is too little to rule out chance.

## Describe, reachability and replicated user data

Different from Go:

- `describe.rs`: frontends older than 1.24 read pollers and status from fields 1 and 2 of the
  response. Rust does not fill those.
- `user_data_replication.rs`: Go asks visibility about removed build IDs while it holds the lock of
  the user data. Rust asks first, and starts over if the removed build IDs have changed meanwhile.
- The derived default clock difference was corrected in the [Matching replication comparison](matching-replication.md).

## Workers

`workers.rs` keeps heartbeats in memory only, as Go does. A namespace belongs to one node, and
after a move its workers appear on the new node with their next heartbeat. A filter that parses
but cannot be evaluated (unknown column, wrong operator) matches nothing instead of failing.

A worker's shutdown puts its instance key into a 30 s cache before its polls are canceled, and a
poll registers before it reads that cache. Keep both orders, otherwise a poll can slip through.
Every poll registers, also one forwarded from a child partition.

## Nexus endpoints

`nexus_endpoints.rs`. The node that owns the key `not-applicable:not-applicable:0` keeps the whole
table in memory. Only List checks the ownership; writes rely on the table version in the database.
The owner compares that version every `matching.nexusEndpointsRefreshInterval` and reloads the table
if another node has changed it. Until then a write after a change by another node fails.

Go quirks that Rust keeps: an update drops the creation time and does not check whether the new name
is taken, and after a rename the old name stays taken until the table is loaded again.

Different from Go: if a request ends during a write, the table is loaded again before the next use,
because the outcome of the write is unknown. Go finds out with the next refresh.

## Matching regression checks at faa0fe20

CI 51571913679 passed both `restart_matching_with_backlog` and
`lose_frontend_while_polling` with all Go, Rust Matching, and Rust Frontend plus Matching.
Matching 51571992099 attempt 2 passed the reference comparison, Rust tests and backlog
interop on SQLite, PostgreSQL and MySQL. The first attempt was cancelled.
These checks do not exercise the deployment version change during continue-as-new.

## Poll registration during a deployment rollback

The deployment poll path in partition_routing.rs returns a queue before the build-ID
lookup. It therefore bypassed the wait added for other user data reads. In parallel with
a rollback write, a poll for the old version could see it as absent and register it with
the deployment workflow. That registration can resynchronize the newer routing config.
GetTaskQueueUserData now waits for writes and saw b_1 instead of the requested b_0.
Go reads under the user data lock both before and after taking the registration turn.
Rust now waits for the owner at both checks. It releases the write lock before calling
the deployment workflow, which itself can write user data.

On GitHub Actions, TestAutoUpgradeWorkflows_NoBouncingBetweenVersions passed 5/5 on
both sides before fixes-4 (51583883258), then failed 5/5 only on Rust (51583056475).
With the registration wait, both this test and the stale-Matching PinnedCaN test passed
5/5 each on both sides (51584862979). The physical queue regression test publishes the
version during a pending write and requires zero unnecessary registration calls.
Go and Rust also passed the separate drain comparison 51571922127 attempt 2.

## Legacy build-ID compatible sets across Matching replacement

Evals `build_handoff` on wip/m4-build-routing (53518b4e, Go pin
6f1263af4e13f70502187053004d4680d582e043) covers a gap between the
unversioned restart_matching_with_backlog check and replication of version sets.
Dispatch evals.yml with scenario=build_handoff and iterations=3. Only
this config enables frontend.workerVersioningDataAPIs and fixes reads
and writes to one partition. Frontend, History and Worker stay Go.

On each fresh queue complete the first workflow task with a1 and no
sticky queue. Add compatible a2, then make incompatible b1 the default.
Signal the old run and start a new one. Wait for a backlog count of two
before replacing Matching. Check the PID and executable, then read back
both ordered sets. A stale a1 poll must return the full Go gRPC status
for NewerBuildExists(a2) without a task. Poll b1 first and require the
new run, then a2 for the old run. Check both workflow and run IDs,
attempt one and successful completion. This tests graceful process
replacement with shared PostgreSQL storage, not abrupt loss or a
multi-partition forwarding race.

Run 51817361543 job 160196084143 passed three iterations on each side.
The baseline verified nine Go restarts. The candidate verified three
each of Rust to Rust, Rust to Go and Go to Rust. No routing difference
was observed and no service or scanner default changed. The earlier
6655e10b comparison 51814985088 covered mixed replacements and the
stale error type and message before adding the same-binary candidate
restart and complete protobuf status comparison.
Full CI 51814911506 passed on 6655e10b. The only subsequent code
changes are in the focused scenario, exercised by 51817361543.

### Combined scanner and Matching verification

`wip/m4-scanner-build-integration` combines 0e37fecd and f0828814.
Keep `application_worker` and `build_handoff` as independent choices in
Evals, the scenario dispatcher and the production matrix script. Only
`build_handoff` uses the single-partition compatibility config. Select
three iterations for nine same-binary Go controls and nine candidate
replacements including both mixed directions. Run CI and the default
scanner matrix on that same merge. The 35 scanner jobs include the two
read-only execution comparisons and both independent SQL guard suites.
The fixture cursor limitation is documented in m9-scanner.md.

## Concurrent assignment rules across Matching replacement

`wip/m4-rule-race` extends the existing `build_handoff` selector on
b925725a. Keep the v2 assignment queue separate from the v1 compatibility
sets. Only the isolated build-handoff config enables the rule API.
Go pin 6f1263af4e13f70502187053004d4680d582e043 checks the caller's
conflict token against the marshalled user-data clock inside UpdateUserData
in service/matching/matching_engine.go. The failure includes both byte
slices, so compare it to the actual seed and winning tokens for each queue.
The winning build and wall clock can differ between baseline and candidate.

On 65e1f053, Actions 51848449741 job 160295406479 passed five iterations
per side. For each owner transition two concurrent RPCs replace
one unconditional rule using the same seed token. Exactly one succeeds and
the other returns FailedPrecondition. Read back the timestamped rule and
token, start a workflow, and wait for its PostgreSQL task row. After the
new PID and executable are verified, check the rule and token again, replay the
stale write and require the same conflict without changing either field.
Use the previous owner's winning token to assign new tasks to the losing
build. Poll that build first for the new execution, then the winner for
the original persisted execution. Both must complete on attempt one.

All 15 Go controls and five each Rust→Rust, Rust→Go and Go→Rust passed.
Both targets won (left 14, right 16). No Rust discrepancy was observed.
The barrier synchronizes client calls and the graceful replacement follows
the acknowledged commit. This does not establish crash recovery during an
in-flight SQL transaction or multi-partition propagation. Matching run
51848473457 passed the Rust tests, pinned reference and PostgreSQL, MySQL
and SQLite backlog comparisons. Scanner behavior is unchanged.
Full CI 51848366454 also passed on 65e1f053, including the service swaps and isolated Worker controls.

## Matching loss inside an assignment transaction

`wip/m4-rule-crash` combines 6df7d39d and ad92400a. Run Evals with
`scenario=build_crash` and `iterations=5`. Code 9a3fda77 keeps the
regular `build_handoff` graceful and uses the same concurrent writers,
v1 compatibility sets and v2 assignment queues. No production hook is
needed. Both Go and Rust issue the user-data update inside an explicit
transaction before updating the reverse index.

The crash comparison requires GitHub Actions, the fixture queue prefix,
loopback PostgreSQL on 5432 as temporal and the exact temporal_baseline
or temporal_rust_matching database. An AFTER UPDATE row trigger matches
only that queue and a one-step version increment. A separate psql session
holds advisory lock (4198,771). Require one granted lock, start the
replacement using the winner's token, then require a waiting transaction
on the same key and an outstanding RPC. Kill and reap only Matching,
cancel the client request to prevent transparent retries, release the
holder and remove the trigger and function. The DDL waits for the writer
transaction to finish. Check the version, encoding, full data bytes and
sorted build mappings against the snapshot taken before this write.
The RPC error only establishes lack of acknowledgement. The SQL snapshot
and the replacement owner's rule and token establish rollback.

Actions 51856514725 job 160321339497 verified 30 SIGKILL rollbacks at
version 2. Five iterations per side covered 15 Go controls and five each
of Rust→Rust, Rust→Go and Go→Rust. The older seed token still failed.
The interrupted update's token worked once, advanced SQL to version 3
and then failed on replay. New tasks reached the retry target while the
persisted workflow stayed assigned to the original winner. Both possible
winners occurred. This covers PostgreSQL before commit, leaving commit
acknowledgement loss and other SQL backends untested. No runtime change
was needed and scanner defaults are unchanged.

Also green on 9a3fda77 were graceful build_handoff 51858243750 (three
iterations per side), Matching 51856517679 (6/6) and full CI 51856201345,
including all 16 SDK combinations and eight isolated Worker comparisons.

## Count-min sketch accuracy sampling (2026-12-25)

CI 51860713230 on 36a7c754 reported 5753 vs 5001 in the distinct-key
accuracy test. Both values include the test's +1 offset. With width 1000
and six rows (including the shadow), 19 zero cells give a rounded linear
count of 5752 using the formula in Go `service/matching/counter/cmsketch.go`.
This is just beyond the 15% bound. Actions 51862161131 on isolated probe
add7373f ran 30,000 independent trials per implementation. Pinned Go
6f1263af exceeded the bound twice at 5000 keys (job 160339517653), and
Rust twice with the original 5753 vs 5001 (job 160339517627). These are
sample counts, not a guarantee about the probability of later failures.

5469104f fixes key hashing and row seeds for the accuracy test only.
Seeding StdRng alone leaves RandomState independent. All 16 fixtures must
pass the original strict bound at every cardinality and the saturation
check. Repeated keys must leave the estimate unchanged. A separate test
checks the precise 19-zero case. Production hashing and estimation are
unchanged. The probe workflow belongs only on wip/m4-sketch-repro.

Both tests passed independently in CI job 160339728216 and Matching job
160341646303 on 5469104f. Matching 51862250786 passed all six jobs,
including the Go reference and PostgreSQL, MySQL and SQLite backlogs.

## Integrated routing recovery and sketch checks (2026-12-26)

983a0c4e combines 5cba9a7f, 83a1003f and 98f68135. The randomized stress
workflow add7373f is absent. Matching 51871730470 passed all six jobs.
Actions 51871733326 verified 30 pre-commit rollbacks at version 2, and
51873532085 verified 30 graceful takeovers. Each scenario ran five
iterations per side, totaling 15 Go controls and five each of Rust→Rust,
Rust→Go and Go→Rust. Both left and right won graceful assignment races.
Full CI 51871727582 passed on 983a0c4e including all eight Worker controls.

## Lost assignment acknowledgment after commit (2026-12-26)

Select `build_ack` with auto services. An in-memory gRPC relay forwards
one replacement to the real Go Frontend. The fixture records its success
and token privately, observes a one-version advance through an independent
PostgreSQL connection and closes the relay before returning the response.
The caller must receive Unavailable and no response. Matching is then
killed and replaced, with a different PID and the expected executable.
The replacement must expose the exact committed rule and token. Retrying
the original request must fail with the precise stale-token error and
leave the SQL row and reverse index unchanged. The queued workflow still
reaches the original winner and the fresh one reaches the new target.

On 86485088, Actions 51871942884 job 160370990322 verified all 30 losses
at version 3 with the same ownership breakdown as above, 14 left and 16
right winners. Full CI 51871917770 passed. This covers caller-side reply
loss after Frontend success on PostgreSQL. It does not inject a database
COMMIT transport failure or a Matching-to-Frontend disconnect. No server
changes were required.

## Routing recovery on 04cbaf5f (2026-12-26)

`wip/m4-routing-main` merges 53231107 into 04cbaf5f at bc3c22d0.
The temporary randomized sketch diagnostic add7373f stays isolated.
Matching 51881901682 passed. Five iterations per side produced 30 graceful
handoffs in 51885211353, 30 interrupted writes rolled back to version 2 in
51883795976 and 30 committed writes recovered at version 3 after reply loss
in 51881904585. These use the disposable single-partition PostgreSQL setup.
Full CI 51881898669 passed on bc3c22d0 including all eight Worker controls.

## Chained build-ID redirects across owners (2026-12-26)

Select `build_redirect` with auto services and five iterations. Go's
`task_queue_partition_manager.go` applies redirects at dispatch and loads
upstream queues when polling the terminal build. Persist a task before
adding winner → bridge → terminal. Replace Matching, read back both rules
and their token, then try terminal → winner. Require FailedPrecondition
with the pinned acyclic error and unchanged SQL data, version and index.
Poll both upstream builds and require the full NewerBuildExists(terminal)
status. Deliver the persisted workflow to terminal. Delete bridge's outgoing
edge, reject the old token and deliver a fresh workflow to bridge.

Actions 51882369412 job 160404509295 on 7c1179cb passed 15 Go controls
and five each Rust→Rust, Rust→Go and Go→Rust. Left won 16 times and right
14. Full CI 51882317924 passed. No service difference was observed for
these single-partition graceful handoffs. Multi-partition forwarding and
concurrent redirect edits during dispatch remain outside this comparison.

## Non-root redirect forwarding after Matching takeover (2026-12-26)

`wip/m4-redirect-forward` integrates bf97edaa and 854a2ba3. Select
`build_forward` with auto services and five iterations. The isolated
config sets two read partitions and one write partition. History writes
to root. A direct Matching poll addresses `/_sys/<queue>/1`, leaves
ForwardedSource empty and has no fallback to a Frontend or root poll.
Matching must forward that child poll to reach the root backlog. For each
workflow ID, inspect `tasks` and `tasks_v2` and require a single matching
row on `/_sys/<queue>/<padded URL-base64 of source build>#0`. The first
workflow is checked before and after replacement. The fresh workflow gets
its own check so a retained row from the first delivery cannot satisfy it.

Read root and child via GetTaskQueueUserData. Compare complete versioned
protobufs at version 2, version 4 after both additions, version 4 again
on the new owner, then version 5 after deleting bridge → terminal. Use
OnlyIfLoaded on the child after edits to exercise propagation to a live
partition. Both upstream polls must name terminal in NewerBuildExists.
The original workflow completes at terminal and a fresh one at bridge.
Both require the expected workflow and run IDs and first delivery.

On b7889817, Actions 51890671898 job 160431138390 passed 15 Go controls
and five each Rust→Rust, Rust→Go and Go→Rust. Logs contain 90 storage
observations, 120 matching user-data snapshots and 60 child deliveries,
30 per target. No runtime difference was observed. This covers forwarding
between partitions on one Matching process per owner. It does not exercise
a network split between simultaneous Matching hosts or child writes.

On the same code, full CI 51890629944 passed including the eight isolated
Worker comparisons. Matching 51890674955 passed all six jobs. Original
single-partition `build_redirect` 51892215047 passed all 18 takeovers.

### Query dispatch and sticky fallback with Go peers

`matching_query` runs only the all-Go baseline and Rust Matching with Go
Frontend, History and Worker. The initial comparison 51931235539 found that
Rust returned `task expired or already completed` for duplicate query replies.
Go returns NotFound with `query task not found, or already expired`. Map the
missing reply in the query handler only, leaving Nexus pending replies intact.
At b8af757b, Actions 51933215600 passed five iterations per side. Each verifies
sticky answers and typed QueryFailed responses with empty history, fallback
when only the normal queue is polled, and a subsequent normal query. Both
normal deliveries replay all four events. All 40 duplicates matched the Go
error. Matching 51933218774 also passed. This covers single-host unversioned
queues and does not establish cross-host forwarding or session behavior.
