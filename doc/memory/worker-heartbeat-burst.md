# Concurrent final heartbeat retries after TCP loss

The focused `worker-heartbeat-burst.yml` experiment extends [the deterministic boundary experiment](worker-heartbeat-deadline-experiment.md). Its Actions-only overlay edits disposable copies of the existing Go and Rust SDK Worker fixtures. The candidate adds at most one retry for Unavailable when the next delay would miss the 10 s deadline and at least 1.2 s remains. It wakes one second before the deadline. Ordinary retries keep their natural jitter.

Each profile starts 12 Go, 12 existing Rust and 12 candidate Rust Workers. Each has a dedicated loopback WorkflowService behind a TCP relay. After checkpoint 1 reaches every service and checkpoint 2 is buffered, the coordinator closes every listener and aborts active connections. Ten seconds later it releases all activities to fail together. The relays reopen 0.25, 5 or 10.5 seconds after release. Observation ends 11.5 seconds after release, potentially before the activity failure report completes.

The `burst` artifact includes process logs and per-profile event timestamps in milliseconds. A recovery means the service recorded checkpoint 2 after a new TCP connection. A TCP accept alone need not deliver a heartbeat. Attempt counts exclude checkpoint 1 and include the initial flush. Go records gRPC Begin events and Rust records calls to the retry closure. These are client-side observations, not counts of network packets or server requests. Retry peaks exclude the initial flush and use a sliding 100 ms window. Store peaks measure successful checkpoint arrivals across the independent services.

## Focused Actions evidence

[Run 52893200693](https://github.com/auenkr/temporal-rs/actions/runs/52893200693) passed at `d7a08f8970d503778eedd2086482f1ca7be85bec` on top of `6d4e662cb`. The earlier startup runs 52891079802 and 52892364431 are excluded. The successful workflow separated the probe path from the output directory and checked both executables before launch. Use manual dispatch for subsequent runs.

Each row covers 12 Workers. The last column counts stores after a reserved wakeup out of all such wakeups. All reserved wakeups in each profile clustered within 100 ms.

| Reopen after release | Worker | TCP reconnects | Stores | Attempts | Peak retries / 100 ms | Peak stores / 100 ms | Stores after reserve / wakeups |
|---|---|---:|---:|---:|---:|---:|---:|
| 250 ms | Go | 12 | 11 | 60 | 8 | 5 | — |
| 250 ms | Rust existing | 12 | 7 | 60 | 8 | 3 | — |
| 250 ms | Rust reserve | 12 | 12 | 66 | 8 | 5 | 5/5 |
| 5 s | Go | 3 | 1 | 62 | 8 | 1 | — |
| 5 s | Rust existing | 9 | 7 | 63 | 9 | 2 | — |
| 5 s | Rust reserve | 11 | 11 | 68 | 11 | 7 | 7/8 |
| 10.5 s | Go | 1 | 0 | 61 | 9 | 0 | — |
| 10.5 s | Rust existing | 0 | 0 | 61 | 8 | 0 | — |
| 10.5 s | Rust reserve | 0 | 0 | 72 | 9 | 0 | 0/8 |

Activity failures spanned 4, 3 and 3 ms respectively. In the 5 s case, seven candidate checkpoints arrived within 100 ms versus a peak of two for existing Rust. The fixed reserve time can synchronize work even with jitter on earlier attempts. Reopening after the deadline produced eight reserve wakeups without a single store. Consider spreading any future reserve within the remaining budget and measuring a shared endpoint under load before adoption.

This is one sample per profile with independent retry jitter and different transport reconnect schedules. Differences in total attempts cannot be attributed solely to the reserve. These results demonstrate recovery after real socket loss, without establishing production throughput, History durability, Worker replacement behavior or statistical superiority over Go. Production policy and the strict eval gate remain unchanged.
