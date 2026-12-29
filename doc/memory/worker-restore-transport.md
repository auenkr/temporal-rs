# Live two-cluster restore transport

Use manual worker-restore-live.yml with path `transport`. Apply the cumulative delta from 9f42e9a5d. This adds a disposable evaluation only. The scoped Rust constructor comes from the remote routing branch. Stock startup, activation guards and deployment selectors are unchanged.

## Evidence

* [Go arm on 45026af30](https://github.com/auenkr/temporal-rs/actions/runs/52592925705/job/162738793303) passed in 13.01s, artifact 18174253887. Worker PID 18900, active and standby Frontend PIDs 18703 and 18740, restore 0dd148ce-3c74-4f25-bb9e-195035f32146. The overall job failed because the subsequent Rust arm timed out without a successful refresh under ring placement.
* [Rust arm on fb2f93e49](https://github.com/auenkr/temporal-rs/actions/runs/52594926582/job/162745704543) passed in 14.38s, artifact 18175913160. Verified Rust executable PID 19441, both sole Matching pollers temporal-system@runnervmdxvd2, Frontend PIDs 19225 and 19262, restore e9ec9dca-3838-448e-9d37-37c27a3d1f03. The existing per-host eval option ensures the Rust host polls alongside the bootstrap Go host. The Go fixture was unchanged and was not repeated. Final manual mode runs both arms with fresh databases.

Each arm used pinned Go 6f1263af4e13f70502187053004d4680d582e043 for both clusters' Frontend, History, Matching and replication Workers. After all four shards acknowledged replication, three unpolled workflows were seeded. Their exact namespace, workflow and run IDs existed in both PostgreSQL execution stores before restore.

The disposable Go build parks the Operator job on an unpolled queue. Its history remained at start and schedule before and after the scoped copy ran with the same decoded input. The Go scoped owner uses its real Admin client and visibility manager without the single-cluster barrier. Each Frontend records a receipt only after its History refresh succeeds. Both arms matched the three expected execution tuples and minimum config version at each receiver, including multiplicity. Both activities completed on attempt one under the selected owner. Stats were three estimated, three processed and zero skipped. Both Admin reads converged on the same restore ID per arm with COMPLETED, close time and increased config version.

## Limits and setup failures

Run 52589005901 saw namespace registration before History replication was ready. Wait for shard acknowledgements before seeding and keep the independent SQL checks. Run 52591372133 used a masked URL copied from formatted logs. The fixture now uses explicit loopback settings. Neither run reached restore.

Receipts count successful calls only. No assertion covers failed RPC attempts, network ordering, failover, endpoint rotation, Rust receivers, default ring allocation or stock system queue consumption. This is separate per-arm evidence, not a combined candidate run.
