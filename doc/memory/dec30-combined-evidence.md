# Combined service validation

The [heartbeat candidate](https://github.com/auenkr/temporal-rs/actions/runs/52593974667/job/162758599924) at `a979f5e05` and the [activity and visibility candidate](https://github.com/auenkr/temporal-rs/actions/runs/52594946654/job/162769519401) at `62883fa44` each passed all 13 jobs. These runs preceded the later RPC retry and pgx changes.

## Focused comparisons

- [Activity retries](https://github.com/auenkr/temporal-rs/actions/runs/52595048235/job/162746121162) passed on the activity candidate with a disposable trigger. [Artifact 18175953044](https://github.com/auenkr/temporal-rs/actions/runs/52595048235/artifacts/18175953044) contains the paired evidence.
- [Matching describe](https://github.com/auenkr/temporal-rs/actions/runs/52597909677/job/162755936678) and [mapped HistoryV2](https://github.com/auenkr/temporal-rs/actions/runs/52597909702/job/162755937241) passed on the combined source at `d56ec9f6e`. These comparisons predate mapped SyncActivity and the further Matching waiting-task changes.
- [Shared RPC checks](https://github.com/auenkr/temporal-rs/actions/runs/52602251809/job/162770867925) passed on `82872b1bc` with the disposable runtime job. Paused time exercises exhausted retry budget and a terminal error following a retry. The same job compared the heartbeat trace against pinned Go and ran Clippy. The live and broad suite jobs were skipped on this focused push.

## Full matrix artifacts

| Artifact | Heartbeat | Activity and visibility |
| --- | --- | --- |
| evals-baseline | 18177651100 | 18176514601 |
| evals-rust_frontend | 18178105681 | 18179296526 |
| evals-rust_history | 18178405170 | 18179046086 |
| evals-rust_matching | 18177257395 | 18177499314 |
| evals-rust_frontend_history | 18177456419 | 18177917865 |
| evals-rust_frontend_matching | 18177488109 | 18178281717 |
| evals-rust_history_matching | 18178046613 | 18177493596 |
| evals-rust_together | 18177142106 | 18176359644 |
