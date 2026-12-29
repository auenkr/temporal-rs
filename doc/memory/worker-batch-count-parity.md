# Query cancellation undercounts after Worker replacement

The strict gate remains **failed**. Both the [restart producer](https://github.com/auenkr/temporal-rs/commit/35ef85002f48f249db1caacbef4336f2f462cfc6)
and the [membership producer](https://github.com/auenkr/temporal-rs/commit/7ec1c1064260a16b06fd24b270baa607c7ca771c)
pin Go at `6f1263af4e13f70502187053004d4680d582e043`, the same gitlink as
`b4d3a0548`. This review uses existing disposable Actions comparisons.

| Comparison | Saved successes | Canceled at stop | Retry rows | Reported / canceled |
|---|---:|---:|---:|---:|
| [Go → Go and Rust → Rust](https://github.com/auenkr/temporal-rs/actions/runs/52502555853/job/162427885399) | 2 | 3 | 8 | 10 / 11 |
| [Go → Rust and Rust → Go](https://github.com/auenkr/temporal-rs/actions/runs/52501088995/job/162422916218) | 2 | 3 | 8 | 10 / 11 |
| [Aligned query, both directions](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452435365) | 2 | 2 | 9 | 11 / 11 |

The [exact membership experiment](https://github.com/auenkr/temporal-rs/actions/runs/52510340791/job/162454251819)
identified the gap in both cross-language directions. The submitted
WorkflowId IN query still selected all eleven pairs during the outage.
Page one covered target-10 and target-11. Target-9 on page two had
already canceled when the fourth request was held and the Worker killed.
The replacement resumed the saved cursor and saw exactly the eight
remaining eligible pairs over pages of 2, 2, 2, 2 and 0. Each target
history had one cancellation request. Both controls remained untouched.
The original restart counts alone cannot identify a particular target.

In Rust, [Pages::record](../../rust/crates/temporal-worker/src/batcher/pages.rs)
keeps partial-page results in memory. The [activity](../../rust/crates/temporal-worker/src/batcher/activity.rs)
heartbeats completed progress and resumes from its page token. The
cancellation query includes only running or paused executions, so a
closed target can disappear before its page contributes to progress.
Adding the estimate or counting every disappeared row as successful
would misclassify unrelated closures. No Rust-specific correction is
supported by the Go control.

For a future fix, retain the two-saved, three-visible interruption and
require eleven reported successes, zero errors and matching histories
and SQL in all four directions. The [uninterrupted chain](worker-batch-public-chain.md)
and aligned controls miss that boundary. The [five-source strict replay](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452592708)
failed five of nine arms, including one incomplete replacement distinct
from the four undercounts. Producer fixtures live on experimental branches.
The manual chain on main does not select these interruptions.
