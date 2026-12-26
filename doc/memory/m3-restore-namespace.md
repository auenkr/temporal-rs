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
