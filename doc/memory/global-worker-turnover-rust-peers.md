# Worker turnover with Rust Frontend, Matching and History

[Actions 52471439464](https://github.com/auenkr/temporal-rs/actions/runs/52471439464)
passed six jobs on attempt 1 at `b38cd9688d5197678faca32ae86381da13800453`.
Each job verified the executable and service arguments of all three Rust
peers and retained their PIDs across four Worker generations. Select
`peers=turnover`, `turnover_history=rust` and `turnover_peers=rust` to reproduce.

The evaluator and server sources match both retained controls. The
[Go baseline](global-worker-lease-turnover.md) used stock Go peers.
The [Rust History control](global-worker-turnover-rust-history.md) kept
Go Frontend and Matching. Neither was rerun. Go was pinned to
`6f1263af4e13f70502187053004d4680d582e043`.

Each row gives the delay in milliseconds from the persisted deadline to
observing an inactive root after three crashes and one graceful stop, rounded
to the nearest millisecond. Polling affects the observed delays.

| Worker sequence | Go peers | Rust peers | Rust peer artifact |
|---|---|---|---|
| Go → Go → Go → Go | 1012, 63, 986, 38 | 666, 363, 427, 41 | 18125765781 |
| Rust → Rust → Rust → Rust | 207, 82, 147, 48 | 861, 750, 767, 42 | 18125386070 |
| Go → Rust → Go → Rust | 119, 487, 353, 44 | 479, 787, 1022, 31 | 18125421048 |
| Rust → Go → Rust → Go | 651, 603, 215, 50 | 411, 393, 936, 42 | 18124258395 |
| Go overlay → Rust → Go overlay → Rust | 295, 348, 465, 33 | 1021, 192, 693, 51 | 18124299500 |
| Rust → Go overlay → Rust → Go overlay | 508, 125, 149, 43 | 924, 1019, 800, 42 | 18125945418 |

As in both controls, 48 renewals maintained the same run per generation.
All 24 leases expired in place with no logical timers within the 30-second
bound. SIGKILL preserved the last Running snapshots. Graceful stop produced
ShuttingDown snapshots without moving the deadline. At final inspection
Rust Matching retained zero keys for every generation. ListWorkers omitted
all 72 keys and DescribeWorker returned NotFound for each.

## First unsupported boundary

No checked lease operation failed. Stock same-namespace takeover in
`temporal-system` stops at `check_namespace` in
`rust/crates/temporal-worker/src/global.rs` before polling. The Rust global
Worker accepts only a dedicated `evals-` namespace. Stock cross-language
sequences therefore alternate namespaces. Only the two CI-only Go Worker
overlays use the same isolated namespace across languages. These results
do not establish production system workflow execution or peer restarts.
