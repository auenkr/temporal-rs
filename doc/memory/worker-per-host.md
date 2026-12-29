# Scoped global Worker ownership per host

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 starts the global manager on each Worker service host separately from the per-namespace manager (service/worker/service.go and worker.go). The latter's ring allocation can suppress a global host when the namespace count is smaller than the host count.

On e0c5c43e5 the isolated global group still used that ring. Set TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1 alongside TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE in a dedicated evals- namespace to run one group per host. This flag alone cannot start the service. The manager watches the namespace registry, keeps the active and deletion checks, and drains the previous group before following a replacement ID. It skips membership allocation, namespace count/options and start reservations. Ordinary placement and batch remain ring-based.

## Evidence

[Actions 52540256627](https://github.com/auenkr/temporal-rs/actions/runs/52540256627) passed on feb102e05c8cb900335e57c04683e8580a6d4aa5. [Artifact 18153277206](https://github.com/auenkr/temporal-rs/actions/runs/52540256627/artifacts/18153277206) retains both traces, logs, histories and runner formatting. The workflow returned to manual dispatch after this run.

* Go's actual manager with a recording SDK factory and no components tolerated duplicate Start and Stop. Two Rust managers with an empty ring and recording runtimes produced the same bytes as Go, ["start-a","start-b","stop-a","stop-b"]. Rust also passed ring reassignment and drain, retry/fatal handling and shared namespace rejection (4 tests total).
* A fresh loopback PostgreSQL pair and pinned Go Frontend, Matching and History served two Rust Worker processes. The fixture set worker.perNamespaceWorkerCount to zero and disabled eager activity execution. Matching showed exactly the two PID identities 33719 and 33869 on default workflow, DLQ activity and classic migration activity queues in evals-migration-3b0d3185-42b2-42e0-b876-1e4b700682d0.
* Before B started, A completed GetMetadata in run 01a2c238-14ae-708d-a8d0-b571e94e0f43. After A stopped, B completed it in 01a2c238-1a59-7242-8c97-b6215167241c. Each recorded one linked schedule, start and completion on attempt one with the expected identity and workflow close. B exited cleanly on SIGTERM. PostgreSQL activity_info_maps, replication_tasks and replication_tasks_dlq each had zero rows.

## Bounds and integration

The live probe used a mock metadata response with real SDK polling and durable History. Matching can retain old poller identities. The second completion establishes surviving ownership independently of that cache. The Go comparison covers manager lifecycle only. This run did not exercise namespace recreation, full component registration, parent-close identity, in-flight reassignment or a live Go Worker. Readiness still marks listener registration. Go's fatal SDK startup behavior, complete shared queue handlers and stock system namespace activation remain separate work.

Apply the net delta over e0c5c43e5. Keep integration's migration list bindings and parent registration, including the worker address argument from d3c545bff. The placement builder follows the fixture bindings and changes no constructor arguments. No production namespace or replication was enabled.
