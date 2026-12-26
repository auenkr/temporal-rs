# System worker service

The worker service runs Temporal's own workflows. It is separate from matching and from user SDK
workers. The `temporal-worker` crate contains shared worker logic and imports neither matching nor
the server. A matching adapter can call its pure request builders without introducing a cycle.

## Registering worker deployments from matching

1. In `go/service/matching/physical_task_queue_manager.go`, a poll checks deployment data for the
   task queue type, takes the registration lock and checks again. The version count check is
   strictly greater than the configured limit so a deployment can remove an old version.
2. `go/service/worker/workerdeployment/client.go` implements `RegisterTaskQueueWorker`. There is no
   worker RPC. In Rust, construct `temporal_worker::deployment::Registration` and call
   `update_with_start(max_id_length)` to validate build ID and deployment name before any RPC.
   The update ID embeds unsigned FarmHash fingerprints of build ID and queue, then the numeric
   task type. Different partitions must send identical IDs. The caller identity is "matching service".
3. Use `describe()` with the routed history client. Only a running deployment counts as existing.
   On NotFound or a closed run, use the visibility manager's CountWorkflowExecutions with
   `VISIBILITY_QUERY` and the namespace ID and name. Reject count >= MatchingMaxDeployments with
   namespace-scoped ResourceExhausted, cause WorkerDeploymentLimits. Propagate other errors.
4. Send the built request to history ExecuteMultiOperation. It starts or reuses the deployment
   workflow and updates it atomically. The start input includes sync batch size 25 and a create
   request ID. The update input carries MatchingMaxTaskQueuesInDeploymentVersion. Both are binary
   protobuf SDK payloads. Never regenerate IDs on retry. Require start and update responses.
5. `util.go` retries incomplete updates and long-history failures. The Go policy starts at 100 ms
   and expires after one minute, bounded by the caller's deadline. A registration outcome of
   `errNoChange` succeeds. Map `errMaxTaskQueuesInVersion` and `errTooManyVersions` to deployment
   limits. Matching owns backoff, hiding low-level failures and waiting for deployment data to
   appear locally before releasing the poll.

`worker-compat.yml` overlays the pinned Go package, runs its actual client with a recording history
transport and a running deployment, and compares 768 pairs of Describe and ExecuteMultiOperation
requests. Outer protobufs are compared as messages, including the exact serialized SDK payload
bytes. This does not exercise a real history server, visibility limits or workflow replay.

## Namespace worker placement

`per_namespace::Allocation` takes the first N owners in the worker membership ring keyed by
namespace ID, then distributes the configured count evenly with the remainder going to the
first owners. A zero count stops polling even with no hosts. A positive count with no hosts
returns an error and should retry. `WorkerPlan` applies the per-namespace SDK defaults and
multiplies concurrent poller and execution limits by the local allocation. Activity rates are
not multiplied. The Go overlay compares 5,850 placements on rings of 1 to 12 hosts.

Go keeps a worker start reservation through startup retries and changes to the enabled
components. It releases that reservation and resets retry backoff when the namespace no
longer needs a local worker. Startup errors and a fatal NamespaceNotFound during polling
are retryable. Other fatal SDK errors wait for a later refresh. The lifecycle test uses
a burst of one token with a 100 second refill interval to catch erroneous reservations.

## SDK and polling

The optional `sdk` feature uses the official Temporal Rust SDK 1.4.0 and SDK Core 0.13.
Cargo feature unification enables vendored protox for SDK definitions. The SDK has its own
generated API messages. Keep them on the SDK side of the boundary. Use RawValue for the
Go SDK's binary/protobuf payload and decode the internal message with temporal-proto.
The Rust worker uses its namespace-bound frontend client for visibility counts. The Go
worker uses the visibility manager directly. The SDK eval routes the original Go activity's
manager through the frontend too, so both count in the same PostgreSQL database.

The eval overlays an adapter and test into the pinned server and eval command. One Go
workflow schedules GetVersionDrainageStatus on two isolated queues. The Go SDK decodes
both results. The test starts a pinned Go execution, waits for the visibility count to
reach one, and checks that both workers report draining. A missing deployment with the
same build ID must report drained. After cancellation the count must reach zero and both
workers must report drained. Both results need fresh check timestamps and no changed
timestamp. Rust accepts binary protobuf input, not legacy JSON.

The same worker registers the schedule ID reservation workflow, named
`temporal-sys-dummy-workflow` in Go. CHASM uses this to reserve the V1 schedule ID during
a rollout. It must create a durable 15 minute timer. The Go driver starts it on both
queues, reads each TimerStarted event, checks StartToFireTimeout, requests cancellation
and requires Canceled from both runs. This exercises actual workflow polling without
waiting for the timer to fire. Each complete cancellation history is read back from the
server and replayed through both SDKs. No marker, timer ID, metadata or event is rewritten.
This leaves timer expiry and replay of open runs as separate cases.

The restart variant stops each SDK after TimerStarted and replaces it before requesting
cancellation. Both workers use the same identity so the raw TimerCanceled attributes can
be compared directly. The test logs both TimerStarted and TimerCanceled and compares every
field, including command event IDs. Both replayers are attempted even if one fails.

Go SDK 1.51 uses commandsHelper.getNextID for timers, derived from the next command's
event ID. Rust SDK 1.4 starts its per-workflow timer counter at 1. TimerOptions exposes
duration, cancellation and summary but no ID override. A matching duration is therefore
insufficient evidence of replay compatibility. SDK Core exposes StartTimer.seq as a u32.
Any alternative sequence allocation must be verified in both directions with the original
histories before the system queue can be used.

GitHub job 159192641268 confirmed that the high-level SDK implementation fails both
directions. Go emitted timer ID 5. Its replayer rejected the Rust timer command. Rust
replay encountered Go's TimerCanceled at event 10 where it expected workflow cancellation.
Also, starting a pinned execution immediately after Worker.Start can race matching's
first versioned poll. Retry only the missing-version-in-task-queue error for one minute
using the same workflow ID. This does not skip or weaken the visibility assertions.

The SDK Core experiment uses activation.history_length plus two for the reservation's
first command. The intervening event is WorkflowTaskCompleted. It uses this sequence for
both StartTimer and CancelTimer. The live poller and replayer share the same activation
handler. This applies only to the single-timer reservation workflow. Other workflow types,
queries and updates are unsupported on this isolated queue.

The retry regression stops the SDK worker, polls the first workflow task with the Go
frontend client and reports an explicit task failure. Its replacement must issue the
timer at the new command event ID. After stopping that worker, the driver sends the same
cancel request twice before restarting. It requires consecutive event IDs, one timer
start, one cancellation request, one cancellation of that same timer and a final canceled
workflow. The two original cross-replay cases stay in the suite alongside these runs.

The manager registers membership and namespace listeners, refreshes every ten minutes,
subscribes to namespace worker count and options, rate limits starts and drains the old
worker before replacement. It takes a NamespaceRuntime implementation. The SDK experiment
is deliberately separate from the production manager until the shared queue is safe.

### Per-namespace registration inventory

Go registers the following on `temporal-sys-per-ns-tq`. Matching does not dispatch by
registered type. Before polling a task kind on this queue, implement every enabled type
of that kind and compare against Go histories. In particular, a worker that implements
one activity cannot join the shared activity queue. External workflows are also prevented
from targeting internal per-namespace queues by CheckInternalPerNsTaskQueueAllowed.

| Component | Workflow names | Activity names |
| --- | --- | --- |
| Deployment | temporal-sys-worker-deployment-workflow | SyncWorkerDeploymentVersion, SyncUnversionedRamp, CheckUnversionedRampUserDataPropagation, IsVersionMissingTaskQueues, DeleteWorkerDeploymentVersion, RegisterWorkerInVersion, DescribeVersionFromWorkerDeployment, SyncDeploymentVersionUserDataFromWorkerDeployment, StartWorkerDeploymentVersionWorkflow, UpdateWorkerControllerInstanceFromDeployment, DeleteWorkerControllerInstanceFromDeployment |
| Version | temporal-sys-worker-deployment-version-workflow | StartWorkerDeploymentWorkflow, SyncDeploymentVersionUserData, CheckWorkerDeploymentUserDataPropagation, CheckIfTaskQueuesHavePollers, GetVersionDrainageStatus, DescribeWorkerControllerInstanceStatus, UpdateWorkerControllerInstance, DeleteWorkerControllerInstance |
| Scheduler when enabled | temporal-sys-scheduler-workflow | StartWorkflow, WatchWorkflow, CancelWorkflow, TerminateWorkflow, MigrateScheduleToChasm |
| Batcher when enabled | temporal-sys-batch-workflow, temporal-sys-batch-workflow-protobuf | BatchActivityWithProtobuf |
| CHASM schedule ID reservation | temporal-sys-dummy-workflow | None |

## Remaining service work

- `service/worker/worker.go` starts the default system worker and dedicated workflow and activity
  workers. Dedicated activities remain registered on the default worker during rolling upgrades.
- `pernamespaceworker.go` watches membership, namespace and configuration changes. It uses the
  namespace ID for ring lookup. Deleted, soft-deleted and standby namespaces must not poll. The
  SDK worker uses the customer namespace, the per-namespace task queue and a binary-first
  converter. Its identity is `temporal-system@<hostname>@<namespace>`.
- `workerdeployment/fx.go` registers both deployment workflow types plus deployment and version
  activities. They need deterministic workflow execution and replay, update and signal handlers,
  queries, child workflows, timers, activities, retries, continue-as-new and compatible payloads.
  Versioned behavior must replay histories in `go/service/worker/workerdeployment/testdata`.
- A usable service also needs the scanner, namespace replicator, parent close policy, scheduler,
  batcher, namespace deletion and restoration, migration and DLQ components. Until the runtime
  and registered components are available the server must reject `worker` startup.

The builder does not perform history calls. The matching adapter holds the deadline, routed
history client, visibility manager and dynamic settings. The Go system worker can execute these
workflows during a matching swap before a Rust workflow runtime is available.

### Matching activities on isolated SDK queues

The enhanced DescribeTaskQueue request uses a v32 deployment ID in the deprecated
build_ids field. The top-level matching version stays unset. Only workflow,
activity and Nexus pollers for that ID count. Both propagation checks wait for
all task queues even after the first error. Go's versioned check measures the
10-second slow-propagation threshold from the first scheduled activity time,
including previous attempts. The unversioned check does not report this metric.

Only the eval adapter connects directly to the single matching process on
7235. Pass the routed matching service, namespace ID and metrics handler to
the activity registration in a server. The live comparison waits for the
pinned worker to register before checking version 1 and querying present
and absent pollers. Keep this queue isolated until every activity is ported.

### Batch workflow interoperability

The frontend submits BatchOperationInput as JSON protobuf, but the Go system
worker's PreferProtoDataConverter emits binary protobuf activity arguments.
Preserve the real task queue during offline history replay. Both persisted
batch names run the same workflow. The activity ID is the next command event
number. The batch_operation_stats memo precedes completion and uses NumSuccess
and NumFailure, whereas the heartbeat uses SuccessCount and ErrorCount.

TestRustFrontendBatchReplay starts a real Rust frontend, stops the Go worker,
submits a termination job, restarts the worker and replays its unmodified
system-queue history with both SDKs. TestDeploymentDrainage also runs live
Go and Rust workers on isolated queues with legacy and explicit target lists,
including a missing execution. Rust currently handles workflow termination,
cancel, signal and delete with explicit targets or a visibility query.
Visibility pagination records only complete pages in the heartbeat. Repeated
signals and cancellations use Go's UUID v5 with the nil namespace and the
same colon-delimited job and target fields. Query batches filter for running
or paused workflows except for deletion and workflow reset. Workflow resets
search forward or backward for a completed task, retaining the first scheduled
task plus one as fallback. Build-ID resets can change the target run before
constructing the deterministic request ID. Workflow options updates and
workflow-bound activity reset, unpause and option updates use the original
batch selector. Standalone activity and Nexus operations use their own
visibility count/list APIs and use the operation's identity and reason,
not the enclosing batch reason. A failed precondition is terminal for
standalone cancellation or termination. The Go frontend is required
until those APIs are routed by the Rust frontend. Admin batches remain.

### Server startup

The namespace service registers the namespace callback and membership listener
before reporting the Go WorkerService health name. Ring ownership follows
membership join. Drain marks health unavailable and cancels processing.
Stop joins the manager before the shared clients and registry shut down.
The SQLite startup test uses a recording runtime to check real ownership
of the system namespace. The CLI stays disabled until the global and shared
queue components can handle every registered task.

### Worker service for one namespace

`components.rs` is the worker of a namespace on the own runtime (`workflow-runtime.md`): scheduler,
batcher and the dummy workflow. The component for worker deployments is missing, and matching does
not look at workflow types, so such a worker would fail deployment tasks. That is why the service
starts only with the feature `worker-batch` and TEMPORAL_WORKER_BATCH_NAMESPACE, which must not be a
system namespace. TEMPORAL_WORKER_NAMESPACE_REPLICATION=true starts it for namespace replication instead or as
well ([m8-namespace-replication.md](m8-namespace-replication.md)); all members of the Worker ring need that part. The regular server continues to reject worker startup. The feature needs no SDK Core.
TEMPORAL_WORKER_BATCH_PAGE_SIZE=2 (default 1000) makes the cursor visible with 15 targets in the
recovery eval. The CLI identity contains the PID of the actual Rust server.

- `batcher.rs` has all operations of Go, including standalone activities, Nexus operations and admin
  batches. Admin batches run only in `temporal-system`, so the service does not reach them yet; only
  tests in the crate do.
- The namespace scheduler injects `HistoryMigrationTarget` using the existing History client.
  Go History creates real schedules. Rust History handles reservations and migration conflicts.
- All workers of the process share one sticky cache, one spec builder and one limit for admin batches.
- The limit for starts of a scheduler follows the dynamic configuration while the worker runs. It is
  the share of this host: rate * local / total.
- `sdk.rs`, `batch*`, `reservation*` still use SDK Core, only for the example `drainage`. They go when
  the deployment activities are on the own runtime.

TestWorkerCLI uses distinct clusters for the Go and Rust services with a Rust
frontend and no SDK poller on the targets. It checks the worker executable,
argument vector, activity heartbeat identity, initial and replacement
workflow task identities, retried activity identity, completion memo,
and one signal per target. Process loss is injected only after a nonempty
page token is persisted. The replacement reuses the namespace, job and
database. The original history is replayed through both SDKs.

SDK Core can evict a workflow with WorkflowExecutionEnding after a successful
terminal command, or CacheMiss when a restarted process receives partial
history. Acknowledge those evictions and discard local state. Nondeterminism
and workflow activation failures still fail the replay check.

### Scheduler and deployment activities

Go's two deployment user-data writers have distinct request shapes. The
version activity uses the version's deployment name, sends both forms of
forget, and propagates routing and version upserts. The deployment activity
uses the outer deployment name and only the original operation. Both
wait for every RPC and retain the maximum version per queue.

Scheduler cancellation and termination send only the workflow ID in the
target and use the original run ID as FirstExecutionRunId. Watch polls
history directly. It follows retry and continue-as-new runs, treats paused
as running, and only fetches the close event after history reports closure.
The close result allowance leaves 1024 bytes for the record. Start overrides
the input namespace with the registered namespace. This is activity support
only. The SDK worker also registers MigrateScheduleToChasm. The stateful scheduler
workflow runs on the server workflow runtime.

### Standalone target RPC comparison

The standalone eval keeps the SDK client, matching, history and workers live.
Only the six final standalone operation RPCs are sent to a recording gRPC
server. Compare the full request including deduplication ID, per-operation
reason and identity. Delete returns NotFound, which counts as success.
Terminate and cancel return FailedPrecondition, which counts as one failure
without retries. The recorder does not verify actual persistence of standalone
operations. End-to-end testing still needs a frontend with those APIs.

### Replay regression evidence

High-level SDK jobs 159192641268 and 159198648890 exposed the mismatch:
Go generated timer ID 5 and the Rust SDK generated ID 1. Neither replayer
accepted the other history. Do not normalize the history. Use a Core
StartTimer sequence equal to the next command event ID, cancel that same
sequence, then issue CancelWorkflowExecution. The first Core compilation
in 159204863633 also showed that WorkerConfig::build returns a String
error. Convert it with anyhow::Error::msg.

Job 159216729914 passed all six live reservation histories and all twelve
Go and Rust replays, plus the matching activity and visibility comparisons.
Both SDKs recorded timer ID 5 normally and after a process restart, then
ID 8 after a failed first workflow task. The duplicate cancel request
produced one cancellation. Run 51518912072 passed both registration
comparison and SDK job 159217785682. Both replayers accepted all four
12-event batch histories from the two workflows on both implementations.
CI 51513461595 verified the manager's startup retry and shutdown behavior.
This integration excludes the experimental server CLI.

Run 51519736217 passed the mixed frontend test in job 159220474157.
The test submitted the job through the Rust frontend while the Go worker
was stopped. After restart, termination and completion counts matched.
Both replayers accepted the 12 original system-queue events. The same job
passed the isolated live worker suite in 10.14 seconds. This evidence is
for edf99e3, before transplanting the worker files onto 55053f0.

### Deployment manager handoff

The isolated takeover queue registers the deployment workflow alongside the scheduler.
The eval fixes the workflow version to VersionDataRevisionNumber (2). Creation with
the original request ID returns the existing token. Manager changes replace it with
workflow time encoded by Go time.Time.MarshalBinary. Manager identity is absent from
the memo. Accepted changes continue as new, while validation failures leave state
unchanged. Save the first run ID before waiting for the final result because the Go
client follows continuations.

Keep this off the shared namespace worker. Version creation and registration,
routing, version summaries, asynchronous propagation and the version workflow
are still missing. The isolated eval exercises an empty deployment only.

The four-run manager handoff passed in Actions 51581273578. The extended case
starts on Rust, decodes the initial memo with Go and sends force-continue-as-new
with a manager override. Go must see that state before the original update sequence.

The five-run handoff and service schedule swap passed on the History integration
in Actions 51587548500. The standard cluster comparison still runs the Go worker.
The deployment handoff uses an isolated queue and the service schedule swap
requires the worker-batch feature.

For the remaining deployment workflows use the 12 run directories under
go/service/worker/workerdeployment/replaytester/testdata/v{0,1,2}. The two JSON
files directly under workerdeployment/testdata are memo fixtures. Go's
replaytester/replay_test.go runs each implementation version against its own and
older histories, with both values of the demotion signal setting, a 100-version
limit, five-minute refresh and three-minute grace. The version workflow receives
no live version getter on replay. Read the recorded value. Keep the update
context on commands inside handlers so they retain the update event group.

### Nonempty deployments and production polling

The deployment-version case in TestScheduleTakeover uses the Go deployment and
version workflows with workflow version 2 and the Rust runtime on one isolated
queue. The example redirects only the start activity's task queue. Production
requests retain the internal per-namespace queue. The version is created by a
History start, not a registered application poller. The test changes binary
metadata, registers a workflow queue and ramps and promotes the version in synchronous mode,
updates the parent summary, rejects deletion and replays closed runs on both
sides. A summary signal must preserve the original creation request ID and
task queue family summary. Routing uses v31 names in the memo and v32 IDs
for the version workflow.

Keep the production guard in place. In particular:

- Registration with pollers, routing changes from the parent, asynchronous
  Matching user data propagation, drainage, deletion, revival, max-version
  eviction and controller operations still need their full Go behavior.
- The isolated workflow records workflowVersion and getMaxVersions. Production
  needs namespace-scoped getters, older-history coverage and the signal paths
  for legacy and current versions. Do not treat a partial workflow as a
  fallback for unsupported tasks on the shared queue.
- System namespace and dedicated workers still need scanner, replication,
  parent-close policy, migration, namespace deletion and restoration, DLQ,
  CHASM scheduler service support, callback and controller registrations. Verify
  rolling upgrades with default and dedicated activity queues.
- General polling remains disabled. Full matrix runs use the Go worker.
  The isolated evals cover opt-in Rust service swaps and task queue handoffs.

Both SDK and native workflow activities use the same Matching request conversion.
Version writes use the version deployment name and include routing and revision
upserts. Deployment writes use the outer name. Wait for the maximum returned
user data version of each queue. Synchronous activation sends batches in sorted
family and task-type order before applying the new routing state. The live eval
reads the workflow queue user data back from Go Matching after Rust ramps to
25% and Go promotes to current. It does not exercise production poller discovery.

### Revision-based routing

Version 2 registration with a routing config writes the root queue without
waiting for every partition. Activation takes a snapshot of queue families
inside the workflow lock, writes ordered batches, then checks the versions
that changed. The version revision increases on status changes. The parent
receives the routing config revision, which is independent. Count pending
propagations before spawning work so automatic continuation cannot lose them.
A forced continuation may bypass pending writes only via the explicit flag
on current histories. Demotion into drainage, reviving and deleting a version
and the parent routing APIs remain guarded.

Job 159591712158 saw a schedule description RPC reset ten seconds after the
sticky worker stopped. The unchanged rerun passed. Retry this read once on
that transport reset while the test context is live. No command, workflow
task failure, replay or state assertion is retried.

### Parent routing follow-up after e289d547

The isolated takeover worker uses M5's History request builders from fbb28955. A canonical deployment workflow ID can run on the takeover queue before a pinned SDK poller starts. Matching then targets the existing parent via update-with-start. Only the example History adapter redirects the child start to that queue. Registration and version sync reuse request IDs across incomplete History responses. Capture the routing timestamp and token before scheduling sync, track pending propagation before the activity can signal back, and remove the revision on failure.

The deployment-parent eval requires a real poller, Matching user data, Rust ramp, Go percentage change, Rust promotion, Go final read, rejection without state mutation, and replay by both runtimes. Verification pending. Keep shared polling disabled. This subset excludes legacy routing, competing versions and missing-queue checks, demotion, unversioned ramp, allow-no-pollers creation, eviction, Bloom-filter limit handling and compute controllers.

On dfcec96b, Worker components 51641986922 passed, including SDK job 159626726286 and the new deployment-parent handoff. M6 owns the History replication stream. Namespace replication in a global Worker remains separate and is not enabled by the per-namespace runtime.

For the next service combination, TestWorkerCLI/rust-matching pairs Rust Frontend, Matching and Worker with Go History. The eval checks every service executable and service argument, the Rust Worker PID before and after its forced restart, task and activity identities, checkpoint recovery, dual replay and exact signal counts against the Go Worker baseline. No Go SDK worker polls this namespace. The worker-batch feature and dedicated namespace remain required.

Worker components 51643580773 on b40d9ea8 passed the mixed batch cluster. Job 159632021307 observed Rust Worker 16388 then 16541 after restart and the latter as activity consumer. TestWorkerCLI/all-rust uses the identical path with Rust History as well. The Go comparison and both mixed cases remain mandatory. This only covers a dedicated batch namespace, not general system queue replacement.

On 9593fabb Worker components 51645308277, SDK job 159637974170, passed with all four Rust executables. Worker 16801 crashed after two targets and 16927 recovered. This is a dedicated namespace result only.

The follow-up integrates fbb28955 and pairs each of the eight Frontend/History/Matching choices with a Go control and Rust Worker candidate. CLI process checks cover each service. Go identities use the hostname and Rust identities use the original and replacement PIDs. Observe both workflow and activity queues in a second namespace after recovery to detect unintended pollers. No shared polling guards change. The full general-purpose matrix still requires a Go Worker.

### Dedicated batch matrix and reset integration

At 08cb8845, CI 51647769503 and Worker components 51647769358 passed. SDK job 159645971538 exercised eight Go controls and eight Rust Worker replacements. Each candidate lost its first process after two targets. The replacement completed the activity, both runtimes replayed history, and the second namespace had no workflow or activity pollers. The all-Rust case used Worker PIDs 29457 and 29594. Preserve this head and 7ce4c79b (M6 integration) when testing M2 bb41805e.

For reset failure 51651897030, artifact 17795990845 recorded two repeated "workflow task command" errors immediately after deployment continuation on Rust History. At 861e37e5 that error includes UpsertWorkflowSearchAttributes. Go parent and version workflows both call getWorkflowVersion on each fresh run, so expect version markers and TemporalChangeVersion upserts even before a reactivation signal. The error alone does not identify the command. M6 c5fa2467 added upsert handling. Run 51653190163 on a8f6d783 passed the live transition with that change and a real Go Worker. Query the latest run because the signal changes INACTIVE or DRAINED to DRAINING, syncs queues and parent, and triggers continuation. This is separate from the dedicated Rust batch poller.

### Official SDK boundary

The optional drainage example uses temporalio-client and temporalio-sdk 1.4.0 for its namespace client, visibility count, activity macros, worker lifecycle and heartbeats. Reservation workflow activations and history replay use temporalio-sdk-core 0.13.0. The batch activity uses the official connection's WorkflowService for counts, pages, mutations, workflow history and resets. Decode the public batch request once from the server envelope. Reuse the existing connection except when the standalone capture test supplies BATCH_FRONTEND_URL. That recorder only accepts target methods, so skip capability discovery on that connection. The single-task handoff uses the same official service for poll, target start and completion. Its Go command markers and internal state still use server bindings.

The server process has a different role. Namespace membership, shard routing, History multi-operation, Matching user-data propagation and admin requests are private server APIs. The official public SDK has no equivalents for those requests. Public task polling exists, but the high-level SDK does not expose Go command event IDs, local activity markers or the server's internal update sequencing. Keep the compatibility runtime, injected service clients and ownership/queue guards. No endpoint changes. The separate official application example is owned by M4.

### Revisioned deployment lifecycle

On the isolated queue, demoting the sole current version to unversioned increments the routing revision. Preserve the Go commit-routing-first and version-demotion-signal-dynamic-config gates before synchronizing the old version. The signal branch commits routing before delivery and tracks the revision until propagation completion. The default comparison uses the blocking update path. At continuation, compare last checked and last changed to select the recorded visibility grace or refresh interval. Count running pinned workflows through the namespace-bound official SDK. Recheck state under the version lock after the count, since promotion or deletion can occur while the activity is in flight.

Skipping drainage never bypasses Matching's poller check. Use a second never-polled queue to exercise successful deletion without timing the poller cache. The controller delete request uses JSON and the controller workflow ID. A missing controller is expected for this case. Wait for earlier upserts before forgetting the version and for propagation before closure. Keep shared polling disabled. Compute-controlled versions, concurrent revival, legacy drainage and multi-version routing transitions remain outside this comparison.

Worker compatibility 51681305820 reached the spare registration assertion after pinned drainage and both rejection paths. A direct registration with nil RoutingConfig takes the legacy route, so its data cannot establish that revisioned removal works. Pass the parent's routing config and wait for the version continuation, which waits for the asynchronous Matching write. Assert the exact revisioned entry exists before requesting deletion.

### Signal demotion and controlled version handoff

The deployment-controller comparison enables signal demotion only for live Rust polling. Both replayers use the default disabled setting and must follow the recorded mutable side effect. Check the external signal command in the closed parent chain. The fixture restores a version with a compute summary through force-continue and starts the pinned Go controller workflow on a separate queue. The Rust activity queries describe-wci through the official SDK. Decode validation_state as JSON, preserve the check time, and publish an error only for failed validation. Go and Rust then process validation signals and the parent must receive each status. Closing the version must also close the live controller. This exercises existing controller instances. Creation with compute config, provider provisioning and config mutation remain guarded.

In 51688402815 the first schedule description after stopping Go hit the RPC deadline before deployment tests ran. A stopped sticky poller can produce either a cancelled stream or a deadline error. Retry that read only once while the enclosing test context is live. Never retry a mutation on that basis.

### Global Worker registration

The worker-batch build accepts TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE for one explicit evals- namespace instead of batch mode. Reuse namespace discovery and lifecycle while keeping temporal-system and other namespaces out of scope. The default queue has the DLQ workflow and high-priority background activities. The dedicated DLQ queue only polls preemptable activities. Parent-close has its own queue and concurrency settings. Rebuild the group when system.enableparentclosepolicyworker changes. Cancel and join siblings before a replacement starts.

Production still requires the remaining default-queue workflows, global placement and rate limits, remote parent-close verification and server-side DLQ APIs. Parent-close forwarding uses the current cluster, dynamic config and the shared remote Frontend resolver. The CLI comparison uses Go History and a deliberately unknown task category to verify routing and non-retryable errors without touching actual DLQ tasks. The separate DLQ and parent-close suites cover success and handoffs.

### Schedule takeover on 02e681b4

[Main attempt 1](https://github.com/auenkr/temporal-rs/actions/runs/51713003467/job/159862620162) failed takeover_test.go line 311 on Go task 162/163 during forced continue-as-new after Rust → Go. Go logged timer 152 due 03:10:42.018 UTC, WatchWorkflow 159 at 03:10:41, then UnhandledCommand and a successful retry at 03:10:42. Go History rejects closure with buffered events. The precise buffered event is unknown without the history trace. Both replayers accepted all three runs (169, 83, 83 events), both continuations occurred and the schedule paused and drained. Four deployment cases passed. Same-SHA candidate job 159784423133 passed (174, 87, 92 events). Keep the zero-failed-task assertion.

Global registration job 159862495293 passed TestGlobalWorkerCLI with one rust-global-16589 identity serving parent-close and DLQ. A later deployment-controller read at line 756 received RST_STREAM CANCEL immediately after switching to Go. Share the schedule query's one retry on deadline or stream cancellation while the outer context is live. Writes and history assertions stay unchanged.

### Global startup after Worker recovery

Combined 2a69673e, bbb8cd8d and M4 40d355f4, including M7 fba0ed64. Keep all six parent-close comparisons and the DLQ handoffs. DescribeTaskQueue must show one Rust identity on both task types for parent-close and default-worker-tq and only the activity type on the dedicated DLQ queue. No system namespace polling. Matching coalesces pollers by identity, so the manager test separately checks repeated same-owner notifications do not start another runtime before ownership loss and drain.

[Global registration job 159907615067](https://github.com/auenkr/temporal-rs/actions/runs/51723922531/job/159907615067) on b3c89988 used one Rust PID 18435 for both jobs. Workflow/activity owner counts were 1/1 on parent-close and default, 0/1 on DLQ activity. The system namespace had none. CI 51723922534, Worker components 51723922531, client interop 51723922597 and formatting 51723922580 all passed. This is dedicated namespace evidence only.

[Drainage probe job 159902472710](https://github.com/auenkr/temporal-rs/actions/runs/51723679601/job/159902472710) on 7c9cc831 showed the signal-mode parent LastChangedTime and LastCheckedTime initially both 1798174247.255279335, then 1798174247.265749890 and 1798174251.287636775 before either rejected delete. The parent can change independently of the delete. The original failing snapshot did not include its changed fields. Retain exact equality after both workflows see the first refreshed summary.

### Official Rust SDK application worker on four Rust services

Dispatch evals.yml with scenario=application_worker and iterations=10.
The comparison uses a fresh PostgreSQL database pair and eval namespace
for each arm. The original Go SDK client drives the same assertions
throughout. The Go SDK worker runs on Go services in baseline and on
Rust services in app_go. In app_rust the harness skips construction of
the Go worker and starts the official temporalio-sdk 1.4.0 application
example instead. Each candidate is compared to baseline and the two
application workers are also compared directly.

[Actions 51768111799](https://github.com/auenkr/temporal-rs/actions/runs/51768111799/job/160038790917)
on b63189fc passed all three arms. Each ran workflow_complete,
workflow_activity, signal, query and visibility_list ten times. They
check the five-event completion history, echo result and activity event
counts, signal payload, query before and after close, and paginated
visibility over three completed workflows. The wait workflow consumes
the existing finish signal and exposes the existing state query.

The four server PIDs and executable paths are checked against the chosen
binary. The application binary is verified through /proc before and after
the scenarios. The worker derives its identity from its PID and namespace.
All 70 workflow histories in app_rust had workflow task starts. All 120
workflow task starts and 40 activity starts matched
rust-sdk-29164@evals-934fdfa1-854c-444a-864b-6a8114d52039.
The app_rust.json artifact records these counts and the executable.
The query result is checked by the driver. Query tasks have no separate
durable task-start identity in history.

The production negative check ran before the worker-batch build and
rejected the unconfigured Rust Worker as expected. Both Rust service
arms opt into a dedicated batch namespace. This comparison checks the
application worker, not system queue coverage or batch ownership across
restarts. The full isolated-worker matrix retains that separate check.
The driver remains Go and this subset excludes restart, cancellation,
updates, timers, child workflows, continue-as-new and retry parity.
No service endpoint changed.

[Full CI 51768115337](https://github.com/auenkr/temporal-rs/actions/runs/51768115337)
also passed on b63189fc, including the general service swaps and isolated
Rust Worker comparison against all eight Go Worker controls in job
160048226901. Those general runs retain the Go SDK application worker.

### Official Rust SDK client and application worker

On 5dc95fbf, dispatch evals.yml with scenario=application_worker and
iterations=10. The three existing arms above are unchanged. A fourth
arm, app_rust_driver, uses the same four Rust services on a fresh pair
of databases. The Go harness supervises processes, probes cluster health
and reads the evidence. This arm branches before Go SDK setup. It never
starts a Go application client or worker. The Rust driver registers the
namespace through the SDK workflow service, waits until it is usable,
and tells the harness to launch a second process as the poller. Both
executables and PIDs are checked. Registration uses the existing public
endpoint. The default Worker guard runs before building worker-batch.

The typed SDK drives workflow starts, results, signals and open and
closed queries. History, visibility pagination and counts use the
official SDK connection's workflow service. The driver checks exact
start and signal identities and every workflow and activity task start.
Query reads have no separate durable caller identity. The harness checks
the reported identities against both child PIDs and the fresh namespace
and validates counts and iteration coverage in app_rust_driver.json.

The first attempt 51780072231 hit a namespace quota during visibility.
Match the Go control's 30-second convergence window and retry throttled
list and count reads only. Never replay the three workflow starts.
Run 51784206420 passed all five scenarios ten times per arm. In namespace
evals-35ff5a10-fde5-4f92-a188-b439e1f6d943, rust-client-24567 had 70
starts and 20 signals, rust-sdk-24572 had 123 workflow and 40 activity
task starts. The full identity is the prefix followed by @ and the
namespace. Workflow task totals may vary with signal delivery timing.
The visibility median was 898 ms versus 129.1 ms in baseline. Rust driver
timings include extra per-run history validation. Treat these as end-to-end
scenario measurements, not an isolated client throughput benchmark.

The same 5dc95fbf passed the second ten-iteration comparison 51786228744
and full CI 51783809337 including the isolated Worker controls. In the
repeat, namespace evals-d336c2f1-caaa-480f-9b27-3b1dccc33edc recorded
rust-client-25338 for 70 starts and 20 signals and rust-sdk-25343 for
123 workflow task starts and 40 activity task starts. The Rust driver's
visibility median remained higher at 694.8 ms versus baseline 134.1 ms.
No quota was raised. Keep the Go controls for comparison.

### Official Rust SDK 1.4.0 across mixed services

Use the `application_worker` scenario in `evals.yml` with ten iterations.
The branch at fe38e3d0 integrates 5af354db and 5dc95fbf. The first three
controls remain the Go baseline, Go application on four Rust services,
and Go driver with Rust poller on four Rust services. Then the official
Rust client and Rust application poller run together on fresh databases
for each of 16 combinations. In `app_rust_driver_N.json`, the low bits
1, 2, 4 and 8 select Rust Frontend, History, Matching and system Worker
respectively. Mask 15 retains the existing `app_rust_driver.json` name.
Mask 0 still uses both Rust application processes on the all-Go cluster.
Each arm checks six distinct PIDs and executable paths. Only the Rust
system Worker receives the isolated batch namespace. Production startup
rejection and the separate restart/ownership controls remain in place.

`application_driver.visibility` sums wall time across the visibility
iterations. `sleep_us` measures explicit 200 ms polling sleeps including
scheduler wake-up delay. `rpc_us` covers `calls` list and count awaits,
including failed calls, transport and SDK retries. `throttles` counts
resource exhaustion surfaced to the outer poll loop. The remaining
scenario time includes three workflow executions and history checks per
iteration. RPC time cannot isolate server CPU or database latency. The
namespace readiness probe runs before these measurements.

Actions 51794847441 passed all 800 samples across the 16 Rust SDK arms
and all three controls passed separately. Each SDK arm checked 70 starts,
20 signals and 40 activity starts. Across arms, histories also confirmed
1,932 workflow task starts. In mask 0 the Rust client and poller had PIDs
31832 and 31837. The 160 visibility samples totaled 161.444 seconds,
including 140.773 seconds of explicit polling sleeps and 3.711 seconds
across 2,456 list/count calls with 698 surfaced throttles. Poll sleeps
accounted for about 87% of elapsed visibility time in this run. No quota
or service endpoint changed. The five scenarios exclude restart and
system queue ownership tests, which remain separate CI gates.

Full CI 51794744229 also passed on fe38e3d0, including the production
rejection gate and isolated Rust Worker against all eight Go Worker controls.

### Visibility throttling with History integration e3085c9e

Actions 51803595828 on ebb8d259 (e3085c9e plus SDK grid and notes
39fff289, with probe instrumentation) passed 16 combinations × five
scenarios × ten iterations and the original controls. In the earlier
51794847441 artifacts, grouping `app_rust_driver*.json` by
`services.frontend.impl` gives 346 throttled out of 1,227 calls on Go
and 352 out of 1,229 on Rust. Those artifacts lacked per-method counters.

The new run used the same official SDK driver for both Frontends.
These totals cover 80 visibility iterations per Frontend, excluding
registration, readiness and the separate controlled probes.

| Frontend | Poll attempts | List throttled / calls | Count throttled / calls | Sleep seconds | SDK read seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| Go | 510 | 48 / 978 | 379 / 462 | 86.467 | 1.626 |
| Rust | 450 | 48 / 857 | 321 / 402 | 74.390 | 1.379 |

The number of reads varies with timing. Both implementations assign
priority 1 to ListWorkflowExecutions and CountWorkflowExecutions in the
same visibility category. Go `common/dynamicconfig/constants.go` and
Rust `temporal-dynamicconfig/src/keys.rs` default to 10 per namespace
per second, burst ratio 1 and global override 0. The eval uses one
Frontend per cluster and leaves these values unchanged.

For equal offered load, inspect `application_driver.visibility.probes`.
After the timed scenarios each arm waits 1.5 seconds before each of three
sequences using an empty-result workflow ID. Uppercase L/C denotes a
successful empty List/Count and lowercase denotes ResourceExhausted.
All 16 arms returned `LCLCLCLCLClclclclclc` and `CLCLCLCLCLclclclclcl`
for reversed 20-call bursts (10.7–28.3 ms). Exactly ten calls succeeded
in each order, consistent with one shared burst of ten. All 320 calls
spaced by 125 ms plus request time succeeded. The probe records timing
and outcomes without asserting a scheduling-sensitive exact cutoff.

For three completed workflows the usual timed poll requires two pages
and a Count. A throttled read restarts the Rust driver's entire poll
after 200 ms, enough for about two new tokens at 10 RPS. The two pages
can consume both before Count. This explains why Count took 700 of 796
throttles despite equal priority. The Go SDK control's outer loop waits
50 ms on failure and checks list cardinality before Count. SDK-internal
retries are outside the outer counters. Compare Frontends with the same
driver and fixed probes. Neither absolute elapsed time nor the different
number of poll attempts demonstrates a server latency difference.
No mutation, quota, service endpoint or scenario assertion changed.

Full CI 51803539896 passed on ebb8d259, including the independent service
swaps, production rejection check and all eight isolated Worker controls.

### SDK workflow execution timeout across mixed services

After ebb8d259 passed all ten main workflows including CI 51820426292,
86c7997b added `execution_timeout` to the dedicated `application_worker`
comparison. Start the existing signal waiter with a three-second workflow
execution timeout and send no signal. The Go driver requires a typed
`temporal.TimeoutError` and the Rust SDK 1.4.0 driver requires
`WorkflowGetResultError::TimedOut`. Both reread the same run and require
contiguous event IDs and exactly execution started, workflow task scheduled,
started and completed, then execution timed out. This excludes a client
deadline, an unpolled queue and workflow task timeout. The original five
cases and worker identity checks remain. Expected starts per iteration
increase from seven to eight while signals stay at two and activities at four.

Actions 51829527188 passed 960 samples across 16 official Rust SDK client
and poller combinations at ten iterations each. All 80 timeout samples on
Go History took 3009.77–3015.49 ms and all 80 on Rust History took
3009.11–3017.06 ms including history validation. The Go baseline and both
Go-driver controls passed ten timeouts each. Timing is observational.
This checks idle execution expiry without retries or cancellation. It does
not cover a worker restart during expiry. Production settings are unchanged.

Full CI 51829453163 passed on 86c7997b, including all eight isolated
Worker comparisons and the unconfigured production Worker rejection.

### Official SDK workflow cancellation with cleanup

Commit 71e4704d combines b823593b and bb33a306 and adds `cancellation`
to `application_worker`. The Go control reuses the pinned cancelWorkflow
and its existing assertions. Wait for the hour-long timer to start before
canceling the specific run. Both workers cancel the timer and run the
`echo` cleanup activity outside the canceled scope. Rust uses a fresh
workflow cancellation token for cleanup, checks the returned payload,
then returns `WorkflowTermination::cancelled()`. Go requires a typed
`temporal.CanceledError` and Rust requires `WorkflowGetResultError::Cancelled`.

Both drivers verify 17 contiguous event IDs and the exact event order.
The initial workflow task starts the timer. The cancel request causes a
second workflow task, timer cancellation and a single completed activity.
The third workflow task closes the execution as canceled. A fired timer,
missing cleanup, additional workflow task or normal completion fails this
check. The five-event execution timeout remains a separate case.

Actions 51837492536 passed 1,120 samples on 16 combinations at ten
iterations of seven scenarios. The 160 cancellations took 90.49–118.56 ms
including the timer readiness check. All 160 timeouts passed. Artifacts
also recorded 1,440 workflow starts and 800 activity starts. The all-Go
baseline, Go application on Rust services and Go driver with Rust poller
each passed another ten cancellations and ten timeouts. These checks cover
cancellation after timer creation. They exclude pre-start cancellation,
concurrent retries and worker replacement during cleanup.

Full CI 51837427074 passed on 71e4704d including production rejection
and isolated Rust Worker comparisons against all eight Go Worker controls.

### Canceling a workflow during a heartbeating activity

`heartbeat_cancel` is the eighth scenario in `application_worker`. Both
Go and Rust activities report the JSON string `ready` every 100 ms with
a two-second heartbeat timeout. The SDK may coalesce heartbeats. The
clients poll DescribeWorkflowExecution on the exact run for up to 30 s
until one started `heartbeatWork` on attempt one has a heartbeat timestamp
and that payload. The Rust driver additionally checks the live worker
identity. A fixed sleep cannot establish this condition. Retryable
activity start events can be recorded only when the activity resolves.

Both SDK workflows wait for cancellation acknowledgment, require a typed
activity cancellation, and execute `echo` in a disconnected scope. Only
an exact `cleanup` result allows workflow cancellation. Both clients
require typed workflow cancellation and 22 contiguous history events.
The activity cancel request precedes the recorded start and cancellation.
The next workflow task schedules cleanup, which completes before the
final workflow task closes the run. Expect ten workflow starts, seven
activity starts and two signals per iteration across all eight scenarios.
This checks cancellation during observed heartbeating. The delivery path
may include a worker control command. The separate `activity_cancel`
example deliberately sends no heartbeats to isolate that path.

Actions 51847183622 passed one iteration across 16 service combinations
and three Go-driver controls on a37ea4d1. The combined revision e52a9ae5
has parents 6df7d39d (divergent reset repair) and a37ea4d1.
Standalone CI 51847115884 passed. On e52a9ae5, Actions 51850336231 passed
1,280 samples across all 16 combinations. The 160 heartbeat cancellations
took 98.40–205.54 ms including readiness and history verification. Each
Go-driver control passed ten additional heartbeat cancellations. The SDK
artifacts recorded 1,600 workflow starts and 1,120 activity starts. The
same combined commit passed all eight divergent reset cases in 51850339516
and full CI 51850332974 including isolated Worker comparisons.

### Official SDK heartbeat timeout and retry

`f3063cd0` adds `heartbeat_retry` as the ninth application scenario. Both
SDK activities generate a UUID on attempt one with no checkpoint input,
record one heartbeat and leave completion pending. Describe must observe
that run's started first attempt with a timestamp and one UUID before the
two-second heartbeat timeout. The sixty-second start-to-close timeout and
maximum of two attempts distinguish this case from ordinary expiry.
Attempt two reads the heartbeat details and returns the recovered string.
The driver compares the observed UUID with the activity payload and typed
workflow result. The exact eleven-event history records a single durable
activity start at event 6 for attempt two with a preceding HEARTBEAT timeout
failure. Completion points to events 5 and 6. The first transient start does
not add another durable activity start. Each iteration therefore counts
11 workflow starts and 8 durable activity starts across all nine scenarios.

Actions 51861732642 passed the single-iteration grid on `f3063cd0`.
The 16 Rust SDK driver artifacts contain 144 samples, 176 workflow starts
and 128 durable activity starts. All 16 retries passed, as did the baseline,
app_go and app_rust controls. This covers server timeout and redelivery
within a running cluster. It does not exercise a process restart between
heartbeats or a late completion by the original pending activity.

The combined revision `fd70f565` has parents `5cba9a7f` and `f3063cd0`.
Actions 51862994579 passed all 1,440 samples (16 combinations × nine
scenarios × ten iterations). The artifacts report 1,760 workflow starts,
1,280 durable activity starts and 160 successful heartbeat retries. The
three controls each passed ten additional heartbeat retries. Full CI
51862991567 passed including the isolated Worker against all eight Go
controls. Atomic reset 51862997689 passed 6/6 and divergent reset
51863000824 passed 8/8 on separate refs at the same commit. Standalone
CI 51861676808 also passed on `f3063cd0`.

### History loss during heartbeat retry

`94edf29b` includes `04cbaf5f` and `231759cc`. Dispatch `evals.yml` with
`scenario=heartbeat_handoff` and `iterations=1`. Actions 51876693550 passed
all eight Frontend, History and Matching combinations with Go Worker. Both
baseline workflows stay on Go History. Each other combination runs one
same-language restart and one language swap. The 16 workflows cover five
Go → Go, four Rust → Rust, three Go → Rust and four Rust → Go recoveries.
Restoring the original binary after each pair adds eight process changes
that are excluded from the recovery counts.

The Go SDK schedules a workflow on the normal queue. An isolated activity
queue and direct WorkflowService calls let the probe retain both task tokens.
After a fresh UUID heartbeat is acknowledged and visible on attempt one,
the harness kills and reaps History without a shutdown flush. It checks the
replacement executable, changed PID, increased range on the same PostgreSQL
shard and unchanged next event ID. Attempt two must return the original
heartbeat payload and a distinct token. A conflicting result on token one
must return the pinned Go NotFound text while attempt two remains started
with unchanged details. Only token two completes. The shared retry assertions
check the typed result, HEARTBEAT failure, references and 11 contiguous events.

The Go SDK maps the stale response to `*serviceerror.NotFound`. Inspect it
with `errors.As` (51872853959). A graceful shutdown stalled in Go History
on the Rust Frontend and Matching combination in 51874547108. The focused
crash fixture exercises abrupt loss explicitly. It does not resolve or test
that graceful shutdown issue. Other handoff scenarios retain their shutdown
and ring removal checks. Separate SDK regression 51878651064 passed all
144 samples across 16 service combinations without injected crashes.
Full CI 51876696872 passed including all eight isolated Worker controls.

### Graceful Go History exit after heartbeat acknowledgement

`383a3e5c` combines `bf97edaa` and `438391f4`. The original failure in
51874547108 occurred with Rust Frontend and Matching. The replacement Go
History process logged receipt of SIGTERM and `history stopped` two ms
apart. That message ends History service shutdown, before the remaining
Fx stop hooks and process exit. The old harness reported `ignored SIGTERM`
when the child had actually received the signal.

`heartbeat_graceful` keeps History and Worker on Go. Each iteration runs
two independent heartbeat workflows and uses SIGTERM, ring removal and
verified replacement for both. The baseline and the Rust Frontend,
Matching and combined cases use separate databases. Each requires a clean
exit, a higher shard range, the original checkpoint, stale rejection and
one completion. `heartbeat_handoff` remains a separate abrupt-loss probe.
The diagnostic listener runs only on localhost in the focused Go History
process. A shutdown lasting three seconds writes a goroutine sample beside
the process log. SIGQUIT after the deadline is diagnostic only and fails
the run even if the process exits before the final cleanup kill.

On `0de10fea`, 51883973953 passed 40 graceful restarts and four final
shutdowns in 18–36 ms each. Stress run 51886173393 reproduced the delay
with Rust Frontend and Go Matching after the all-Go control passed. See
`rust_frontend-logs/10-history-go.log.stacks` and the 60-second dump in
`10-history-go.log`. Goroutine 5322 waited at service_resolver.go:154
while holding listenerLock acquired at line 144. Goroutine 62 on the same
resolver needed the read lock at line 502 in emitEvent before it could
return from refreshRingWorker and run shutdownWG.Done. The pinned Go
resolver waits one minute before warning and releasing the lock. The
harness killed the process at exactly that deadline. This identifies a Go
membership shutdown race and a harness deadline collision. It does not
establish which event triggered the original run, which had no stacks.

`ea67d165` allows 75 seconds only for Go History to exit after SIGTERM.
The pinned Go runtime and Rust services are unchanged. Forced termination
always fails the graceful check. The change allows the upstream resolver's
own timeout to elapse and does not eliminate its lock contention.

On `ea67d165`, Actions 51889124765 passed 20 iterations per combination
(160 restarts and four final exits, maximum 29.82 ms). Actions 51893443309
passed 30 more per combination (240 restarts and four final exits, maximum
43.45 ms). All 408 SIGTERM records show exit status zero. Neither run
encountered the rare lock wait, so natural exit after the resolver's
one-minute warning remains unobserved. Crash control 51889127820 passed
16 recoveries across eight combinations independently. Full CI 51889130890
passed including the eight isolated Worker comparisons.
