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

## What still needs an SDK runtime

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

### Server startup

The namespace service registers the namespace callback and membership listener
before reporting the Go WorkerService health name. Ring ownership follows the
server's membership join. Drain marks health unavailable and cancels processing,
then stop joins the manager before shared clients and the registry shut down.
The SQLite startup test injects a recording runtime to check real ownership
of the system namespace. The CLI remains disabled until all shared-queue
components and global work are available.
