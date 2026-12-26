# Namespace restore workflow

The M7 system workflow inventory in `go/service/worker/restorenamespace/fx.go`
registers the workflow and two activities separately. The Rust workflow can
run with Go activity owners. General default queue polling stays disabled.
The eval's `--restore-only` mode registers the workflow alone. Go uses
`LocalActivityWorkerOnly` to leave both activity tokens to the test driver.
No real namespace is refreshed or transitioned by these probes.

`RestoreVersion` is an int64. The fixture uses 9007199254740993 to expose
loss through floating point JSON conversions. The workflow emits the same
job on both activities. `RefreshExecutions` uses a 20-year start-to-close
limit, a one-minute heartbeat and 10s / 1.7 / 5min retry policy. Only a
successful refresh writes `RestoreStats`, before `CompleteRestore` with a
one-minute timeout and 1s / 2 / 1min retry policy. A superseded restore
returns a non-retryable `NamespaceRestoreStopped` from either activity.
An early stop must leave no memo or completion task. A late stop retains
the memo. The frontend reads the same key when the refresh is no longer
pending. The live probes hold the token across owner switches, inspect
workflow-task identities and activity inputs, then replay each closed
history with the pinned Go implementation and the Rust registry.

On 6fab8aeb261955b580bdd7de50e00f1c29437a43 (base bf97edaa), Worker
51889706889 passed. SDK job 160429006558 recorded all six restore cases
in 25.39s. Go-first and Rust-first each covered success, refresh stopped
and completion stopped. CI 51889706874 job 160434084080 passed the Go
baseline and service swaps plus all eight isolated Worker controls. The
separate optional 16-way application SDK comparison was skipped. These
checks establish workflow history and command compatibility. They do not
exercise real namespace mutations or port the activity implementations.

## Activity workers on disposable service fixtures

The follow-up uses the server's real activity task queues with the pinned
Go workflow and Rust activities, then reverses the roles. The Go activities
consume in-process visibility and registry adapters. Rust uses generated
WorkflowService and AdminService clients on loopback. The fixture has no
production credentials and serves only two artificial clusters. The Rust
example requires GitHub Actions, a dedicated evals- namespace and a
restore-fixture- queue. No default worker registration changed.

At 73bade7b Worker 51900397566 SDK job 160463674034 passed six cases in
2.39 seconds. Both implementations counted four entries over two pages,
retried transient Unavailable on active before standby, treated NotFound
as gone, counted two terminal errors on one execution as one skip and sent
archetype 123 for a numeric division. Each refresh required config version
47. Supersession produced no writes. Failover closed Failed on the new
active once. Both replay engines accepted all six histories.

The adapter uses fixed cluster addresses and serialized refreshes with a
configured request rate. It does not implement dynamic per-business-ID
routing, dynamic concurrency, registry caching or the Go worker metrics.
A stale config version returns a retryable activity error. Real namespace
mutations and multi-host routing remain outside this disposable comparison.

## Durable retry evidence

Main 6fab8aeb passed all eight post-landing workflows, including CI
51898021249 and 35 scanner jobs in 51898021162. The activity changes are
separate. At ab90def69447b1b181abf7643b2eb6ffb5513e33 Worker 51904106340
SDK job 160475178077 passed eight restore activity cases with dual replay
in 26.77 seconds. CI 51904106330 passed including the service swaps and
eight isolated Worker controls. The earlier 73bade7b CI 51900268801 also
passed.

For recovery the fixture waits for a server-visible heartbeat containing
page token 00 ff 03, two processed entries, estimate four, a nonzero start
time and ListingDone false. It fails the second listing once and loses the
completion reply after recording Completed. Both refresh and completion
finished on attempt two. The trace had one count, one first page, two
second-page listings, no repeated first-page refreshes and one close.
The Go activity trial took 12.11 seconds and Rust took 12.18 seconds.
This proves same-implementation retry across activity attempts. The
workflow owner uses the other implementation. A worker process swap in
the middle of the heartbeat retry remains untested.

### Cross-language activity retry handoff

The two `restore-fixture-swap` cases keep the workflow poller running and replace
only the activity poller, Go to Rust and Rust to Go. Wait for the scheduled
second refresh attempt with the first owner's identity and failure in History.
A heartbeat alone does not prove that the failed attempt has finished. Before
stopping that owner, decode the persisted binary token `00 ff 03`, two of four
processed, zero skipped and the original start time. The replacement must keep
that timestamp, resume page two without recounting or repeating page one, and
produce the same ordered two-cluster refresh calls and one skipped execution.
The fixture commits completion but loses its reply. The replacement retries
completion against completed state with exactly one close in the trace. Both
retried activities must show the replacement identity on attempt two. Replay
each history in both languages. These are loopback Actions fixtures only. The
production Worker still does not poll for restore activities.

### Integration with SQL visibility, OpenAPI and repaired History

`worker/m3-restore-history-sql` combines `d8e46635` with `5c2b546c` from common
base `6fab8aeb`. The two sides change disjoint paths. The merge preserves the
History, SQL and OpenAPI trees from the first parent. The only activity poller
added by the restore side is the scheduler example's `--restore-activities`
mode. It requires GitHub Actions, an `evals-` namespace, a `restore-fixture-`
queue and a loopback frontend. Both Admin clients and visibility use fixed
IPv4 loopback with nonzero fixture ports. No server startup or global Worker
registration changes are required. The standalone Worker run 51913638310 and
CI 51913638240 passed on `5c2b546c`. For the merge, verify the SDK job lists
all ten restore cases (five scenarios with both initial owners) independently
of the service swap matrix. These fixture comparisons do not exercise live
cross-cluster namespace mutation.

### System Worker registration audit and live restore probe

The combined `df48cc7d` passed CI 51922145195 and Worker 51922145204.
SDK job 160533092725 ran all ten cases. The retry handoffs took 12.12 s
(Go to Rust) and 12.13 s (Rust to Go).

Compare Go `service/worker/fx.go` and component registrations with Rust
`global.rs`, `components.rs` and server `services/worker.rs` before enabling
shared polling. Rust has isolated DLQ and parent-close workers and opt-in task
queue and History scanners. The namespace runtime has scheduler, dummy and
batch components. Namespace replication is an independent consumer. A complete
shared Worker still needs these Go registrations and dependencies:

- DeleteNamespace, ReclaimResources and DeleteExecutions, including their local
  activities, visibility and deletion activities.
- Catchup, ForceReplication and V2, NamespaceHandover and V2, task queue user
  data replication, the sharded parent, shard and task queue workflows, and
  both migration activity sets. Scheduler migration alone does not cover these.
- Execution scanner and deployment/version/drainage registrations on the
  correct production queues. Isolated example replay does not enable them.
- Restore with dynamic cluster routing, registry convergence, configurable
  concurrency and rate, authenticated clients and shared queue interoperability.
  Rust History also guards task refresh for non-workflow CHASM archetypes.

`TestRestoreWorkerCLI` swaps only the Worker binary on Rust Frontend, History
and Matching, using fresh PostgreSQL stores. Go runs the operator's original
system job. Rust copies its validated input to an isolated namespace, checks
both task types for zero system pollers and terminates the unpolled original.
This tests a live single-cluster restore with a visible open execution. It does
not demonstrate production system-queue ownership or remote-cluster routing.

Rust requires `worker-batch`, `TEMPORAL_WORKER_RESTORE_EVAL=1`, Actions,
`TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=evals-restore-<unique>`, PostgreSQL
`temporal_restore_eval` on 127.0.0.1:5432 over TCP without connection attributes,
and a local plaintext Frontend on 127.0.0.1:7233. The target must be that
namespace plus `-target`. This scope check runs before refresh or close.
