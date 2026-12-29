# Application worker death during a local activity

[Actions 52513836138, job 162465939794](https://github.com/auenkr/temporal-rs/actions/runs/52513836138/job/162465939794) passed at `8fbb5e66b9ba98cb10a031d8fdf665c60ce8c16f` on top of `b5debd448`. Public Temporal Go SDK v1.51.0 ran against separate all-Go (pin `6f1263af4e13f70502187053004d4680d582e043`) and all-Rust stacks with disposable PostgreSQL 17.5. The final [manual workflow](../../.github/workflows/temporal-sdk-local-activity.yml) selects this case with `loss=true`. The default preserves [graceful replacement](sdk-local-activity.md).

| Stack | Input | Run | Killed → replacement PID | Local attempts by process |
| --- | --- | --- | --- | --- |
| Go | 41 | 01a2c1a6-17c7-7997-be56-095ad37771c0 | 22946 → 22954 | 1 → 1 |
| Go | 42 | 01a2c1a6-3f80-770d-b6b3-cc617ef2d0f1 | 23070 → 23079 | 1 → 1, 2 |
| Rust | 41 | 4cc7faff-d620-42a5-bcb7-a1807ef0ef73 | 23429 → 23450 | 1 → 1 |
| Rust | 42 | e80f5ba5-b7f9-4c89-9e76-16c206a9e418 | 23565 → 23573 | 1 → 1, 2 |

The first callback records the run ID, attempt and PID, then blocks without returning. The driver requires that exact record, reads public history, kills and reaps the worker with SIGKILL, then reads history again before starting its replacement. Both snapshots in every run contained only workflow start, task schedule and task start at event 3 with the original identity. Neither contained a marker.

The first workflow task timed out once with StartToClose referencing events 2 and 3. The replacement repeated attempt 1. Input 41 succeeded immediately. Input 42 deliberately failed once on the replacement and retried locally. Each final history contained exactly one successful LocalActivity marker followed by the resume signal, one selected remote echo and completion. Decoded marker result, remote input and workflow output matched. Offline SDK replay passed and the callback ledger contained no further executions. The paired job compared normalized results and event summaries.

Local work can repeat before its marker is durable. External effects need their own idempotency. This fixture kills the polling process before it returns a result. It does not test a lost completion reply, external side effects, server loss, mixed stacks or direct SQL persistence. The driver and servers stayed up.

[Artifact 18140824188](https://github.com/auenkr/temporal-rs/actions/runs/52513836138/artifacts/18140824188) retains both snapshots, final histories, callback records, death evidence and server manifests for seven days. SHA-256 `02eed4479498019600a04b95c0b72a6ce0373e2c96925e2b71b1d217f04cc2d4`.
