# Combined service validation

The [heartbeat candidate](https://github.com/auenkr/temporal-rs/actions/runs/52593974667/job/162758599924) at `a979f5e05` and the [activity and visibility candidate](https://github.com/auenkr/temporal-rs/actions/runs/52594946654/job/162769519401) at `62883fa44` each passed all 13 jobs. These runs preceded the later RPC retry and pgx changes.

The [combined revision](https://github.com/auenkr/temporal-rs/actions/runs/52598296933/job/162776580939) at `cb796a2ab` also passed all 13 jobs. It descends directly from the corrected schedule and batch revision. The later transfer candidate, including mapped SyncActivity, requires separate validation.

## Focused comparisons

- [PostgreSQL persistence](https://github.com/auenkr/temporal-rs/actions/runs/52603288043/job/162774447178) passed on combined source `07fd199c1`. The runner reported separate successes for TestRustVisibilityCamelCursor on postgres12 and postgres12_pgx. [Artifact 18179059372](https://github.com/auenkr/temporal-rs/actions/runs/52603288043/artifacts/18179059372) retains the suite log. This focused job omitted MySQL, SQLite and reset fences.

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

The third run retained baseline 18180620183, Frontend 18179496395, History 18178628185, Matching 18180275522, Frontend and History 18178239519, Frontend and Matching 18179394025, History and Matching 18179592945, and all Rust 18180456176. Each artifact was nonempty and unexpired at inspection.
