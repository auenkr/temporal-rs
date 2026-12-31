# Shutdown while cluster metadata is blocked after schema verification

[Baseline 53021369412](https://github.com/auenkr/temporal-rs/actions/runs/53021369412) at b001a63b3 reproduced a second startup wait after the [schema verification fix](frontend-history-startup-shutdown.md). Both pinned Go and release Rust History were still running five seconds after SIGTERM. PostgreSQL showed the fixture still blocked their AccessShareLock on cluster_metadata_info. Neither History listener accepted a TCP connection at the sampled points.

The [cluster initializer](../../rust/crates/temporal-server/src/startup/cluster.rs) opens the startup persistence factory, applies metadata and loads cluster settings. The initial SELECT can wait on a table lock after pool acquisition. No statement or lock timeout is configured here. The service start deadline begins later. The baseline establishes a wait exceeding five seconds, without measuring its eventual duration.

At ba3f68180 the [shared startup path](../../rust/crates/temporal-server/src/startup/mod.rs) prepares process configuration and cluster metadata before building any services. It polls the same pinned stop future during preparation. Shutdown can now return successfully while this read is pending. Normal startup still builds services in the existing order, initializes system namespaces and drains started services on shutdown. SQL retry policy and timeouts are unchanged.

[Focused Actions 53023803517](https://github.com/auenkr/temporal-rs/actions/runs/53023803517) passed on ba3f68180. [Artifact](https://github.com/auenkr/temporal-rs/actions/runs/53023803517/artifacts/18355140987) includes pending startup and normal cluster logs. The [test](../../evals/cmd/evals/metadata_shutdown_test.go) uses independent disposable PostgreSQL databases and requires the specific blocker before signaling.

- Rust logged cancellation during cluster metadata initialization and exited with status 0 in 1,000 µs. The regression limit is two seconds.
- Go remained blocked at five seconds. The harness verified SIGKILL cleanup before releasing its lock. This control did not exit gracefully.
- Both stores had zero metadata rows after rollback. Fresh clusters with each History implementation passed readiness and membership checks, then returned the expected workflow result with one signal, one timer start and fire, and one completion. Go and Rust formatting passed.

This tests a blocked read before service construction. It does not establish cancellation behavior during a metadata write, service construction, system namespace initialization or later membership waits. No production database or full CI was used.
