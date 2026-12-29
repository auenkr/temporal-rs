# Worker health during graceful drain

Base `55723adcc` includes the [system namespace startup check](worker-preflight.md).
Go pin `6f1263af4e13f70502187053004d4680d582e043`.

Go Service.Stop in service/worker/service.go marks the named Worker service
NOT_SERVING, stops components, closes visibility and calls gRPC GracefulStop.
Rust startup/running.rs calls Service::drain, stops gRPC and then calls
Service::stop. Previously Worker::drain signaled cancellation but only
Worker::stop joined manager tasks. That allowed the listener to close
while tasks were still stopping.

The scoped change joins tasks after cancellation and membership eviction
inside Worker::drain. Worker::stop keeps its fallback join. Draining the
handle vector leaves nothing to join twice. No delay was added to the
runtime. The enclosing service stop deadline still applies. A stalled
component can now keep the NOT_SERVING listener open until that deadline.
No selectors, namespace guards or activation settings change.

## Comparison boundary

* Pinned Go uses the actual Service.Stop and workerManager.Stop with an
  SDK worker whose Stop waits on a channel. An Actions-only helper supplies
  an idle scanner. The test initializes named health directly, runs the
  loopback gRPC server and checks visibility closes only after release.
* Rust exercises run_until and namespace_service with in-memory SQLite,
  real membership and an injected recording namespace runtime. The runtime
  holds cancellation until released. This test observes system namespace
  allocation but never registers an SDK poller.
* Both observe the named health watch before and during shutdown and issue
  a fresh unary check on a new connection after 2.2 seconds, longer than
  Rust's default two-second gRPC grace. After release they check listener
  closure. The delay is test-only.
* A separate Rust process uses disposable PostgreSQL, an absent
  evals-drain selector and SIGTERM. It checks the named health watch,
  successful process exit and stop logs. No user workflow runs.

These tests do not establish stock startup, real in-flight SDK work,
full manager ordering, cross-host reassignment, unbounded drain behavior
or parity of the unnamed gRPC health service.

## Evidence and integration

[Actions 52535304538](https://github.com/auenkr/temporal-rs/actions/runs/52535304538)
passed on `91543769af2b4060484abf9587ddce2c04c03b97` after runner formatting.
Artifact 18150218001 includes both byte-identical traces,
`["SERVING","NOT_SERVING","NOT_SERVING","closed"]`, the process log,
pin, revision and formatting patch. The SIGTERM process reported the
transition and exited successfully. Logs showed membership departure and
Worker stop. PostgreSQL contained only temporal-system and zero executions.

The runtime delta is confined to Worker::drain in
rust/crates/temporal-server/src/services/worker.rs. Retain the preflight
in Worker::start. The paired test extends tests/startup/worker.rs and uses
the two worker-drain Go overlays under evals/scripts.
