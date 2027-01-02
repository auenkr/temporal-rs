# First standard-build dedicated queue

Base `ba63d0b2bd10a60233f659c1265d51a8d02a2a33` on top of the
[registration inventory](worker-readiness.md). Go pin
`6f1263af4e13f70502187053004d4680d582e043`. The audit describes its
original snapshot. This change adds one standard-build isolated queue.

[Go Processor.Start](../../go/service/worker/parentclosepolicy/processor.go#L73)
constructs its own worker. No default queue activity copies are required.
This makes parent close the smallest complete independent system queue.
The default binary still refuses an unscoped Worker. No routes change.

## Admission and lifecycle

The standard [isolated builder](../../rust/crates/temporal-server/src/services/worker/isolated.rs)
accepts the pair `TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE=evals-parent-<uuid>`
and `TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE_ID=<actual namespace UUID>`.
Both UUIDs must be canonical and non-nil. Use a disposable cluster and one
externally fenced Worker. The name suffix and database ID can differ. All
other Worker environment settings are rejected for this profile. Existing
loopback membership and SQL endpoint restrictions still apply. The build
rejects global namespaces, disabled parent processing and worker counts
other than one. No new feature flag or default service is enabled.

The [runtime](../../rust/crates/temporal-server/src/services/worker/isolated/parent.rs)
uses NamespaceManager's ring allocation and checks the current name-to-ID
mapping, local status, component list and a 1/1 plan before starting. The
manager can wait for namespace registration. Listener readiness does not mean
that a worker has acquired the queue. The manager drains a predecessor before
starting a replacement. Disabling parent close cancels its child token.
The pinned registry checks every child name and ID before the first History
call and leaves remote forwarding unavailable. The Go per-host global
processor supports broader traffic. This isolated profile deliberately
cannot process cross-namespace or cross-cluster children. Never combine it
with another owner in the same namespace. A ring allocation cannot fence an
independent Go process or a partitioned cluster.

[Go fixture](../../evals/worker-readiness/parent_test.go.inc) uses the real
processor with a recording SDK factory and the pinned dynamic defaults.
[Rust fixture](../../rust/crates/temporal-server/src/services/worker/isolated/parent/tests.rs)
uses the standard runtime, an empty loopback gRPC Frontend, held polls and a
refused GetSystemInfo. The nine-line comparison covers options, exact
registration kinds and names, successful start and stop, then failed start
without stop. Rust separately checks four workflow polls including sticky
traffic, four activity polls, a shutdown RPC for both task kinds and runtime
return. The Go factory records lifecycle calls without real SDK polling.
The [activity fixture](../../rust/crates/temporal-worker/src/parent_close.rs)
uses an in-memory History stub. No test connects to a shared queue or changes
routing. Full server bootstrap, live delivery and rolling upgrades remain
outside this fixture. [Earlier host turnover](worker-parent-hosts.md) used a
different feature-build profile.

## Queue requirements and remaining estimates

W/A counts below are workflow and activity names. Estimates are engineering
weeks for one experienced contributor with functioning peer RPCs, dedicated
CI and disposable stores. They include provider composition, fencing and
focused mixed tests. They exclude backend ports, production soak and work
by other owners. Dependencies overlap, so do not sum the ranges. Only the
parent rows are a fresh runtime comparison here. Other rows combine source
review with earlier [global manifests](worker-global-registration.md).

| Priority and queue | Go requirement | Rust boundary and remaining work | Weeks |
|---|---|---|---:|
| P0 `temporal-sys-processor-parent-close-policy` | 1/1, `temporal-sys-parent-close-policy-workflow` and `temporal-sys-parent-close-policy-activity` | 1/1 isolated. Prove production placement, forwarding and mixed in-flight cancellation with owner fencing | 1–3 |
| P0 `default-worker-tq` | 11/46 including local registrations and compatibility copies | Standard profile closed. Compose DLQ, six classic migration workflows, three deletion workflows and restore with all providers and verify upgrade copies | 2–4 after dependencies |
| P1 `temporal-sys-dlq-activity-tq` | 0/3 delete, read, re-enqueue | 0/3 on the feature path. Verify admin destinations, partial writes and default copies | 1–2 |
| P1 `temporal-sys-migration-activity-tq` | 0/13 | Full injected set, scoped reads only cover a subset. Bind writes, target authorization and retry checkpoints | 3–6 |
| P1 `temporal-sys-migration-sharded-activity-tq` | 3/15, sharded prefix plus target description and batch replication | Full injected set. Verify child recovery and dedicated versus default copies | 3–6 |
| P1 `temporal-sys-delete-namespace-activity-tq` | 0/2 ensure empty and delete executions | Guarded fixtures. Require deletion fencing, paging, progress recovery and final checks | 3–6 |
| P1 `temporal-sys-per-ns-tq` | Up to 6/25 with batch and scheduler enabled | Standard scoped subset up to 4/6. Unify both deployment workflows and 19 activities including legacy ramp, controller and cleanup | 4–8 |
| P2 `temporal-sys-worker-controller-per-ns-tq` | External controller and validation workflows plus activity struct | Private controller subsets. Verify provider registration, crash recovery and scaling identity | 4–8 |
| P2 task queue, history and executions scan queues | Each enabled queue binds 3/3 in Go | Rust subsets by provider. Verify cross-registration and repair safety independently | 1–3 each |
| P2 build ID and three schedule invariant queues | Each 1/1 | Detection and scoped providers. Verify repair permissions, conflict handling and resumption | 1–2 each |

[Go manager](../../go/service/worker/worker.go#L73) copies dedicated activities
onto the default queue. Its full in-tree set comprises 3 DLQ, 13 classic,
15 sharded, 2 restore, 11 deletion local and 2 deletion remote activities.
See [deletion registration](../../go/service/worker/deletenamespace/fx.go#L88),
[restore](../../go/service/worker/restorenamespace/fx.go#L54),
[scanner placement](../../go/service/worker/scanner/scanner.go#L271) and
[Rust queue checks](../../rust/crates/temporal-worker/src/global/queue_registration.rs).
The existing 72-row test compares a subset without deletion and restore.
The standard parent selector constructs none of these other queues. Shared
admission still needs one integrated run with each enabled provider set.

## GitHub Actions evidence

The base-exclusive implementation range is
`ba63d0b2bd10a60233f659c1265d51a8d02a2a33..9daa6251a66e0eb8d87abf49358347ec944318a5`.
[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/53261938494)
passed on `52bf28e582a53634f6d1231f6638de76a573a9eb`. Use the full range
including the child-target guard. [Final comparison](https://github.com/auenkr/temporal-rs/actions/runs/53262168587/job/164943454504)
passed at `9daa6251a66e0eb8d87abf49358347ec944318a5` with pinned Go.
[Artifact 18452057082](https://github.com/auenkr/temporal-rs/actions/runs/53262168587/artifacts/18452057082)
contains both equal manifests, revision, Go pin, test logs and runner patch.
Both use `temporal-system@127.0.0.1:7239`, four pollers per task kind and
1,000 slots per kind. The Go processor test, six standard server tests,
three Worker tests and both library Clippy checks passed. Mixed targets
made zero History calls, while the valid control made two. The evidence
commit applies the exact Go and Rust formatting patch from the runner.
