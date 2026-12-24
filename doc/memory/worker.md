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

The SDK Core handler uses activation.history_length plus two for the reservation's
first command. The intervening event is WorkflowTaskCompleted. It uses this sequence for
both StartTimer and CancelTimer. The live poller and replayer share the same activation
handler. The sequence rule is specific to the first command of these workflows.
Queries and updates remain unsupported on this isolated queue.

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
including a missing execution. Rust's batch activity currently supports
explicit workflow termination only. Other operations and visibility scans
must be added before the Rust worker can poll the shared queue.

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
