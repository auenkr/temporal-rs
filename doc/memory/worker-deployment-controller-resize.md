# Private rate-based worker-set resizing

Take the net delta from `191715d00` through the tip of `wip/dec30-controller-resize`. Select controller_resize alone in deployment-provision-live. This starts the controller directly in a disposable namespace on eval-controller-switch. The earlier test-invoke controls and all server startup guards remain separate. The resize registry accepts only the primary workflow group with test-worker-set, rate-based and no external configuration.

[Actions 52636660588, job 162887987484](https://github.com/auenkr/temporal-rs/actions/runs/52636660588/job/162887987484) passed at `55bb2e22e`. [Artifact 18195745490](https://github.com/auenkr/temporal-rs/actions/runs/52636660588/artifacts/18195745490) contains resize-bounds.json, three binary histories, live.log, the final capacity file and two run-specific resize receipts. [Source inspection](https://github.com/auenkr/temporal-rs/actions/runs/52634001641) used Go 6f1263af4e13f70502187053004d4680d582e043 and auto-scaled-workers 782664acf475.

The pinned algorithm stores the planned count after applying bounds, step limits and cooldowns in worker_count. The raw demand estimate is not a persisted observation. Independent file-backed provider state records the applied count. Both start at one. The fixed configuration uses one to four workers, an upward step of two, one downward step per poll, EWMA alpha one and an 80-second poll interval. Eleven Go decision vectors matched Rust, including the minimum, maximum, cooldowns, no-sync quiet period, backlog and arrival inputs.

| Incoming controller | Simulated stats | Planned | Observed |
| --- | --- | --- | --- |
| Go after Rust | Arrival 100, processing 2, backlog 1000 | 3 | 1 → 3 |
| Rust after Go | Idle | 2 | 3 → 2 |
| Go after Rust | Continued state readback | 2 | 2 |

Each stats timer fired while the previous worker was stopped. The replacement ran PullStats, UpdateWorkerSetSize and ValidateSpec. Each resize was limited to two attempts and a two-minute start-to-close timeout. Both provider calls succeeded on attempt one. Rust preserved the Go scale-up timestamp and per-consumer estimate of two, zeroed the idle rates and recorded the scale-down timestamp. The final Go reader recovered the count in the same workflow chain. Both SDKs replayed all three closed runs. There were exactly two provider receipts.

This covers the controller workflow and simulated activities with one queue and fixed settings. It does not exercise public deployment provisioning, actual worker launches, arbitrary rate configurations, provider failures or production activation.
