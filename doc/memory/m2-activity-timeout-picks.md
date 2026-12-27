# M2 activity timeout fixture picks

Base `95940bdf` (`wip/m2-history-raw-switches`) already binds the retry stamp and all four namespace failure limits, including aggregate warning handling. Do not replay `48063ca8`, `6a5a29c5` or the Rust hunk of `2ffa36fd`. Go stays at `6f1263af4e13f70502187053004d4680d582e043`.

1. `cd479e01`: shared failure-limit helpers, namespace boundaries, final/paused and enabled controls from `7c72d100` (52069071065 passed).
2. `2dda6c9e`: heartbeat timeout retention and timeout-first from `2eb0c6c3` (52069870467 passed). Requires the first pick's shared probe and retry helpers.
3. This commit: original expiration precedence and unpolled takeover from `3dd7270e` (52070429641 passed). Uses M2's existing pause/reset and History swap helpers; follows pick 2 for the cumulative runner.

In a disposable Actions job with the original PostgreSQL and pinned binary setup, invoke `bash scripts/history-activity-failure-limits.sh` from `evals` separately with no argument, then `final`, `paused`, `enabled`, `timeout`, `timeout_first`, `expiration`. Start each with `DYNAMIC_CONFIG=config/activity-failure-limits.yaml`. Only `enabled` appends the stamp override to its copy and compares against `paused`; only `timeout_first` substitutes its own config. Do not merge YAML settings into M2 defaults.

No branch-specific workflow, Rust changes or restart refactor included. Keep `scheduler_unlimited` downtime in M2's SwapHistory if adding overdue restart later. Original pass evidence does not validate these integrated picks. Combined 52071563936 and public poll 52072123177 are excluded pending results.
