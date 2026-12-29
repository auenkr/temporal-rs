# Repeated global Worker replacement under sustained renewal

[Actions 52463022575](https://github.com/auenkr/temporal-rs/actions/runs/52463022575)
passed six disposable clusters on `ea8afbf365c72c970023f259c988fda1aca33235`.
Use `peers=turnover` for this bounded fixture. Frontend, Matching and History
stayed on Go `6f1263af4e13f70502187053004d4680d582e043` with unchanged PIDs.
Each row has three SIGKILL replacements followed by one graceful shutdown.
Times are milliseconds from each persisted deadline until an inactive root
with no logical timers was observed, rounded to the nearest millisecond.

| Worker sequence | Namespace | Observation delays in order (ms) | Artifact |
|---|---|---|---|
| Go → Go → Go → Go | temporal-system | 1012, 63, 986, 38 | 18120069716 |
| Rust → Rust → Rust → Rust | dedicated | 207, 82, 147, 48 | 18120964203 |
| Go → Rust → Go → Rust | alternating | 119, 487, 353, 44 | 18121657636 |
| Rust → Go → Rust → Go | alternating | 651, 603, 215, 50 | 18122635652 |
| Go overlay → Rust → Go overlay → Rust | evals-global-crash | 295, 348, 465, 33 | 18122286869 |
| Rust → Go overlay → Rust → Go overlay | evals-global-crash | 508, 125, 149, 43 | 18121033147 |

All 24 generations established a complete three-queue baseline and renewed
twice in the same run. Each beat and deadline increment remained within
55–65 seconds. The 90-second lease and 30-second expiry observation bound
were unchanged. Each replacement had a fresh PID, group, run and three
instance keys. Human-readable poll identities can recur. Old entries were
compared with the exact saved snapshots and excluded from live counts.
No duplicate live queue or premature loss of a checked snapshot was observed.

Matching retains snapshots longer than the durable lease. Its pinned defaults
are a five-minute entry TTL and a one-minute eviction sweep. At the first
check after each replacement's second renewal the predecessor still had
three Running snapshots. By the fourth generation the first had none.
Three ShuttingDown snapshots remained after final lease expiry. At 365 seconds
after graceful stop all 72 keys were absent from ListWorkers and returned
NotFound from DescribeWorker. All 24 persisted roots were still inactive.
These are sampled observations, not exact registry eviction times.

The aggregate test budget is 23 minutes with a 24-minute executor timeout
for turnover only. The [namespace-only Go overlay](global-worker-lease-crash.md)
keeps Rust in an evals namespace. Stock cross-language sequences alternate
namespaces. This exercise covers Worker leases only, without application
workflow traffic, production activation or a temporal-system Rust takeover.
