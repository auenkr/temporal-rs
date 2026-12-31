# Staggering the last heartbeat retry

This extends [the TCP reconnect eval](worker-heartbeat-burst.md) from `1caca76da`. In each of three repeats per outage, 48 Workers share the failure barrier. Groups of 12 use Go, existing Rust, fixed Rust or staggered Rust. Each Worker has a separate TCP relay and loopback service. The fixed and staggered overlays use the same Unavailable eligibility check, require at least 1.2 seconds left when the ordinary delay would cross the deadline, and allow one reserve. Fixed wakes 1,000 ms before the deadline. Staggered Worker i wakes 500 + 50 × i ms before it for i = 0 through 11. This deliberately assigns distinct slots. A deployment with independently drawn jitter could have collisions.

The coordinator checks that each observed reserve leads to a send within 10 seconds of the initial flush, that a new connection precedes storage, and that the late profile never stores checkpoint 2. The artifact retains Worker logs, timing JSON for each repeat and the summary. Attempts include the initial flush and exclude checkpoint 1. Peak retries exclude the initial flush. All peaks use sliding 100 ms windows within a single group of 12. Reserve peaks count wakeups, store peaks count checkpoint 2 arrivals. Go gRPC Begin and Rust retry closure entries represent client attempts. The service fixtures do not measure shared server saturation or durable History writes.

## Results

[Focused run 52893926284](https://github.com/auenkr/temporal-rs/actions/runs/52893926284) passed at `ae0e376cc6e92d50078ba23d336e4728909ef45f`. The nine barriers released activities within 4–5 ms. Each row covers 36 Workers. Stores show each repeat out of 12, attempts are totals and peaks are the highest across repeats.

| Reopen | Policy | Stores | Total stored | Attempts | Peak retries | Peak reserves | Peak stores |
|---|---|---|---:|---:|---:|---:|---:|
| 250 ms | Go | 12/12/12 | 36 | 178 | 11 | 0 | 3 |
| 250 ms | Existing | 6/8/8 | 22 | 174 | 11 | 0 | 2 |
| 250 ms | Fixed | 12/12/12 | 36 | 196 | 12 | 6 | 6 |
| 250 ms | Staggered | 12/12/12 | 36 | 182 | 11 | 2 | 2 |
| 5 s | Go | 2/0/0 | 2 | 182 | 10 | 0 | 2 |
| 5 s | Existing | 3/6/5 | 14 | 182 | 12 | 0 | 2 |
| 5 s | Fixed | 10/9/10 | 29 | 206 | 11 | 10 | 7 |
| 5 s | Staggered | 11/11/8 | 30 | 205 | 10 | 3 | 3 |
| 10.5 s | Go | 0/0/0 | 0 | 185 | 11 | 0 | 0 |
| 10.5 s | Existing | 0/0/0 | 0 | 184 | 10 | 0 | 0 |
| 10.5 s | Fixed | 0/0/0 | 0 | 216 | 11 | 11 | 0 |
| 10.5 s | Staggered | 0/0/0 | 0 | 216 | 10 | 3 | 0 |

At 5 s, fixed reserve peaks were 9, 10 and 5 versus 3, 2 and 2 staggered. Stores after a reserve occurred for 17 of 24 fixed wakeups and 11 of 16 staggered wakeups. Independent jitter and reconnect timing affected eligibility before either policy took effect. The one-checkpoint difference in overall recovery is inconclusive. Staggering spread the final wave while earlier retries still produced a high peak. After the deadline both proposals spent 32 more attempts than existing Rust with no recovery. The late profile had similar eligibility counts (31 fixed and 29 staggered), yet peak wakeups fell from 11 to 3.

The branch retains manual dispatch for the repeated experiment. The earlier stalled run 52891079802 targeted a different checkout and was excluded. No runtime or strict gate changes.
