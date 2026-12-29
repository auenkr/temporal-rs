# Persisted local activity decision across History replacement

[Run 52515866332, job 162472831777](https://github.com/auenkr/temporal-rs/actions/runs/52515866332/job/162472831777) passed at `efe0b82719ed0a63150ec4354a787e302c4d4518` on the consolidated `64f92e99f` base. The [manual workflow](../../.github/workflows/temporal-sdk-local-history.yml) uses the official Go SDK v1.51.0, Go server pin `6f1263af4e13f70502187053004d4680d582e043` and disposable PostgreSQL 17.5. An earlier YAML error in 52515796295 prevented any job from starting. Only the corrected run exercised services.

| History | Run | History PIDs | Application worker PIDs |
| --- | --- | --- | --- |
| Go → Rust | 01a2c1b2-3a99-7ace-97e9-c878140584ba | 25330 → 25504 | 25467 → 25608 |
| Rust → Go | e0e41298-e556-4d8d-b7d8-b02dbc81c39d | 25728 → 25900 | 25884 → 26003 |

The first worker ran local attempts 1 and 2 for input 42, observed by the driver through the callback ledger and public marker. It exited cleanly before replacement. The launcher changed History once per arm on the same database, keeping Go Frontend, Matching and system Worker processes fixed. A fresh application worker started only after both open SQL checks and public readback. It received the resume signal and executed EchoEven once at attempt 1. Closed SDK replay added no callbacks. Both normalized results were 42, even, attempt 2.

The public history prefix before and after each swap ended at the sole LocalActivity marker, event 5. SQL confirmed next event 6 with identical namespace, shard, branch, run and history digest, a running current pointer and open visibility. Four open samples each rejected five corrupted snapshots. The final 16 events matched SQL event by event, with the same branch, one completed execution, one current pointer and one closed visibility row per arm. The isolated mode guard test and formatting passed.

[Artifact 18141904976](https://github.com/auenkr/temporal-rs/actions/runs/52515866332/artifacts/18141904976) retains process manifests, SDK histories, callbacks and SQL evidence for seven days. SHA-256 `85f6082358258d3794aafd2ae3ecdb71e8cc6937400320f637ed4953c40cedb1`.

This covers one retried even decision per direction at a settled marker boundary. It excludes mid-attempt loss, concurrent writes and other service replacements. SQL visibility was sampled separately from execution persistence. No server change was needed. Integrate the complete branch delta from `64f92e99f` so the final workflow stays manual-only.
