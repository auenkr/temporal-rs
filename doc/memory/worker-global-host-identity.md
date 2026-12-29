# Identity of scoped global Workers

Use the net change from 7cc690096 through the final wip/dec29-global-host-identity tip, including the temporal-worker Cargo dependency and lock entry for the already locked gethostname 1.1.0. Apply over the [per-host integration](worker-host-integration.md) or its equivalent. The earlier PID evidence in [placement](worker-per-host.md) belongs to the pre-identity revision. No constructor, queue registration, namespace, startup or drain changes are required.

Go 6f1263af4e13f70502187053004d4680d582e043 service/worker/worker.go uses HostInfo.Identity for the default and dedicated workers. The key detail is service/worker/fx.go HostInfoProvider, which supplies os.Hostname. The standalone parent processor receives the advertised service address through the membership provider instead. On the same OS host Matching coalesces global pollers with equal identities. Counting poller rows alone cannot establish process count.

[Run 52543727573](https://github.com/auenkr/temporal-rs/actions/runs/52543727573) failed workflow parsing before jobs. [Run 52543817197](https://github.com/auenkr/temporal-rs/actions/runs/52543817197) timed out expecting two default queue poller identities in Go. Both Go process logs recorded temporal-system@runnervmdxvd2 for global queues despite distinct service ports. Discard the intermediate address-based implementation.

[Run 52545626728](https://github.com/auenkr/temporal-rs/actions/runs/52545626728) passed on e0e52e1578798f4389666486ff81b34988a96eb2. [Artifact 18155362174](https://github.com/auenkr/temporal-rs/actions/runs/52545626728/artifacts/18155362174) contains the seven matching rows per arm, logs, manager traces and both Rust activity histories. The workflow returned to manual dispatch and runner formatting was applied.

* Default workflow and activity, DLQ activity, classic migration activity and sharded migration activity each had exactly one hostname identity on both sides.
* Parent workflow and activity each had exactly two addresses, 127.0.0.1 ports 7239 and 7249. Both Rust processes ran on the same runner. The ring-mode and scanner identity controls stayed unchanged.
* Rust PID 31966 was the sole Worker for run 01a2c251-319f-718e-8fcc-d2852a9657e8. After its exit PID 32128 was the sole Worker for 01a2c251-3749-78ab-9794-4e300b9d6bd8. Both completed the mock GetMetadata activity on attempt one with the hostname identity and linked History events. The read-only SQL check found zero activity_info_maps, replication_tasks and replication_tasks_dlq rows in each disposable database.

The live Go arm only observed pollers in its stock namespace. Rust used a fresh evals-migration- namespace and the per-host opt-in. Both arms used pinned Go peers. Coalescing does not establish concurrent load balancing, work by each process on every queue, multi-machine behavior or stock Rust activation.
