# SDK local activity decisions and restart replay

[Run 52512122806, job 162460226233](https://github.com/auenkr/temporal-rs/actions/runs/52512122806/job/162460226233) passed on `34116cfe16bbc66294f0de7e3e5a3d556fbf281b` from `91ec31a0e`. The official Temporal Go SDK v1.51.0 application used public APIs against four Go services at `6f1263af4e13f70502187053004d4680d582e043` and then four Rust services. Each stack used fresh disposable PostgreSQL 17.5 databases. The launcher checked server executables and PIDs before and after. The workflow is now manual-only.

| Stack | Input | Workflow run | Application PIDs | Local attempts | Remote activity |
| --- | --- | --- | --- | --- | --- |
| Go | 41 | 01a2c19c-2a06-7b05-bce5-21d0d593482c | 22989 → 22998 | 1 | EchoOdd |
| Go | 42 | 01a2c19c-2db9-75c7-8f1d-642745ae2d6d | 23025 → 23035 | 1, 2 | EchoEven |
| Rust | 41 | 9ca143db-9f34-4ffc-8458-bb3a3fece19a | 23299 → 23317 | 1 | EchoOdd |
| Rust | 42 | e41d88f8-a29e-428f-bd91-8bd635b8f676 | 23326 → 23334 | 1, 2 | EchoEven |

The [application](../../evals/cmd/sdk-canary/local_activity.go) deliberately failed the first even attempt with a 100 ms initial retry interval. Each history contained one successful LocalActivity marker, including the retry case. The retry happened within the SDK with no server timer. The marker result, selected remote input and public workflow result agreed on value, parity and successful attempt. The paired job compared the normalized results and ordered event summaries.

The driver waited for the marker through public history, stopped the first polling process cleanly, started a distinct worker and signaled the same run. The replacement executed the selected remote echo once. After both workers exited, the driver replayed the complete history with the SDK workflow replayer. Per-run callback ledgers matched only the original local attempts and the replacement's single remote call.

[Artifact 18140692468](https://github.com/auenkr/temporal-rs/actions/runs/52512122806/artifacts/18140692468) contains public histories, ledgers, results and service manifests with seven-day retention. SHA-256 is `c15c590a0d5cc05af088dcaa1dab4ec565265a7031fdd21d0c3c408dc3543b19`.

This is a Temporal equivalent of the Cadence probe. The driver and servers remained alive. No mid-attempt loss, retry exhaustion, long timer backoff, mixed stacks, server failover or direct SQL reconciliation was exercised.
