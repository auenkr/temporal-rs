# Sequential parent-close processor replacement

Base `6029d87b708b837b280f5e3d4aa5841d802976e4` adds the [isolated
standard build](worker-parent-composition.md). The [Actions job](../../.github/workflows/worker-parent-sequential.yml)
checks Go `6f1263af4e13f70502187053004d4680d582e043` and builds `temporal-server`
with default features. Run only in Actions on a disposable PostgreSQL service.

The [fixture](../../evals/worker-readiness/parent_fixture.py) changes the runner's
Go checkout for two purposes. It suppresses unrelated Worker pollers and
substitutes the disposable SDK namespace in `Processor.Start`. It also returns
a synthetic InvalidArgument after the first child-only termination commits in
History. This forces the activity retry policy to handle an ambiguous outcome
without relying on network timing. The fault models a lost success at the
activity boundary. It does not simulate a transport disconnect. Inspect
`fixture.patch` in the artifact for the exact changes. The pinned Go workflow,
activity and Rust binary receive no test hooks.

The [test](../../evals/cmd/evals/parent_sequential_test.go) uses distinct database
pairs for Go to Go, Go to Rust and Rust to Go. Go Frontend, Matching and History
remain in place during each swap. A separate application queue creates three
real children under ABANDON, so automatic parent closure cannot produce the
expected effects. The application worker stops. The harness submits two equal
signals to a single processor run before launching either owner. It waits for
the failed attempt to appear in pending state, sends SIGTERM, waits for process
exit and then starts the replacement on a distinct port. Matching can retain
old poller identities after shutdown. Use process exit and identities recorded
in history to establish who executed the tasks.

## Remaining production work in priority order

1. Coordinate dispatch and exclusive ownership. Both History implementations
   normally target `temporal-system`. This test submits processor signals
   directly to an isolated local namespace. Keep standard admission closed
   until routing and cross-process fencing cover real workers and failover.
2. Establish child authorization and forwarding for cross-namespace and
   remote active-cluster batches. Preserve the isolated registry's full-batch
   namespace and UUID checks. Production needs a separately authorized path.
3. Verify process loss during execution, partitioned membership, longer retry
   chains, and production-scale queue drainage. A graceful stop with a durable
   pending retry covers only one ownership transition. Cancellation here means
   a durable cancellation request. Application code decides when to exit.
