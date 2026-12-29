# Schedule and batch integration

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52591642329) passed all 13 jobs on `3ad6196f6`, including [checks](https://github.com/auenkr/temporal-rs/actions/runs/52591642329/job/162734688006) and [comparison](https://github.com/auenkr/temporal-rs/actions/runs/52591642329/job/162750242356).

The earlier [run on 0f9fbfc4d](https://github.com/auenkr/temporal-rs/actions/runs/52588457184) passed its [matrix](https://github.com/auenkr/temporal-rs/actions/runs/52588457184/job/162744012951) but failed Clippy. Moving the version-specific poller check out of the SDK removed the compatibility annotation for the pinned enhanced Matching request. The correction scopes the exception to the request construction and keeps the same wire fields.

| Artifact | Earlier ID | Corrected ID |
| --- | --- | --- |
| evals-baseline | 18174642544 | 18174918243 |
| evals-rust_frontend | 18174543397 | 18175872278 |
| evals-rust_history | 18174103982 | 18176084387 |
| evals-rust_matching | 18175657975 | 18175672417 |
| evals-rust_frontend_history | 18175082300 | 18175004399 |
| evals-rust_frontend_matching | 18176351061 | 18177155165 |
| evals-rust_history_matching | 18174682415 | 18176241968 |
| evals-rust_together | 18175551915 | 18174899241 |

The [closing-target undercount](worker-batch-count-parity.md) remains open. Later heartbeat, SQL visibility and stale activity token revisions have separate checks.
