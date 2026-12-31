# Go and Rust source Worker replacement for query cancellation

[Focused Actions 52915615322](https://github.com/auenkr/temporal-rs/actions/runs/52915615322) passed on `d87d94ea276d2ab2a7e4ee4ebd078437cbab261e` above `0ee5cc8dd`. Dispatch `worker-query-ledger.yml` with `rust_source=true`. The [Rust source Worker](../../rust/evals/query_source.rs) uses temporal-workflow's existing registry, signal channel and external cancellation future. Actions copies it into an example target after preparing the server. No runtime capability or production registration change was needed.

| Source Worker and History | Worker PIDs | Competing caller | Acknowledgments | Verified credits |
|---|---|---|---:|---:|
| Go to Rust | 31077 → 31194 | No | 11 | 11/11 |
| Rust to Go | 31195 → 31302 | No | 11 | 11/11 |
| Go to Rust | 31309 → 31425 | Yes | 11 | 10/11 |
| Rust to Go | 31427 → 31534 | Yes | 11 | 10/11 |

The [driver](../../evals/worker/testdata/query_source_test.go) checks each process executable and maps each initiation's workflow-task completion event ID to the recorded Worker identity. Exactly the first three commands came from the original process and the remaining eight from its replacement. The first process was killed, History switched language, and a new Worker replayed the same workflow with sticky caching disabled. Both implementations used the eleven exact ordered pairs persisted in the start input. Only eight members still appeared in the running query before the competing cancellation.

Each winning event had to match the exact source run and the initiation for that target. In each competing case an independent caller closed the last member before resumption. Its sole cancellation event retained the independent identity and no external origin. The excluded target received no cancellation. Every member had one request and one canceled close.

This extends the [Go-only source comparison](worker-query-source-attribution.md). The Go SDK still runs the target workflows. The language changes of source Worker and History were paired. These are workflow-issued commands with eval-side attribution, not the production batch activity or a corrected public count. The [strict batch gate](worker-batch-count-parity.md) remains unchanged.
