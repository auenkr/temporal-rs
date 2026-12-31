# Independent final heartbeat retry timing

The [assigned-slot experiment](worker-heartbeat-stagger.md) avoided collisions by construction. This extension samples a margin independently for each Worker with replacement from 500 through 1,050 integer milliseconds before the deadline. Each profile reuses the same five sets of margins in seed order 17, 43, 101, 211, 509. Only the margins are seeded. Natural backoff jitter, socket reconnection and scheduling still vary. The fixed margin is 1,000 ms. Assigned slots span the same range as random draws in 50 ms steps. The fixed policy therefore also differs in average timing.

Each outage affects 60 SDK Workers together, 12 each for Go, existing Rust, fixed, assigned and random Rust. Relays drop live connections ten seconds before the activity failure barrier, then reopen 250 ms, 5 s or 10.5 s after release. The service must record checkpoint 2 after reconnection to count as recovered. Reserve sends must precede the 10 s deadline. The eval checks for early wakeup with 20 ms tolerance. The late profile must have no stores. Each Worker has a separate loopback endpoint, so shared outage timing does not model shared server queues or History durability.

## Evidence

[Focused Actions run 52898021624](https://github.com/auenkr/temporal-rs/actions/runs/52898021624) passed all 15 barriers at `3bf2bdbdd95911a81d803e24b01aa943a2e035ee` above `a5a16236f`. Each row totals 60 Workers. Peaks are maxima across five repeats, measured within a single group of 12 in sliding 100 ms windows. Attempts include the initial flush, retry peaks exclude it. Go counts gRPC Begin and Rust counts retry closure entries. Reserve peaks count wakeups and store peaks count arrivals of checkpoint 2.

| Reopen | Policy | Stored | Attempts | Peak retries | Peak reserves | Peak stores |
|---|---|---:|---:|---:|---:|---:|
| 250 ms | Go | 59 | 299 | 11 | 0 | 4 |
| 250 ms | Existing | 38 | 292 | 10 | 0 | 3 |
| 250 ms | Fixed | 60 | 305 | 10 | 4 | 4 |
| 250 ms | Assigned | 60 | 313 | 12 | 2 | 3 |
| 250 ms | Random | 60 | 328 | 12 | 4 | 4 |
| 5 s | Go | 3 | 310 | 11 | 0 | 1 |
| 5 s | Existing | 30 | 306 | 11 | 0 | 2 |
| 5 s | Fixed | 52 | 332 | 11 | 8 | 6 |
| 5 s | Assigned | 50 | 346 | 11 | 3 | 3 |
| 5 s | Random | 47 | 343 | 10 | 4 | 3 |
| 10.5 s | Go | 0 | 308 | 10 | 0 | 0 |
| 10.5 s | Existing | 0 | 308 | 12 | 0 | 0 |
| 10.5 s | Fixed | 0 | 360 | 11 | 11 | 0 |
| 10.5 s | Assigned | 0 | 360 | 10 | 3 | 0 |
| 10.5 s | Random | 0 | 360 | 12 | 5 | 0 |

With a 5 s reopening, random reduced the worst reserve and store peaks by half versus fixed, with five fewer recoveries. Eligibility varied before the final retry (29 fixed, 39 assigned, 35 random), so the recovery difference cannot be isolated to timing. With a 10.5 s reopening, fixed and random each had 52 eligible Workers. Random reduced the reserve peak in every repeat but exceeded the assigned peak in every repeat. Earlier retries still reached 12 in 100 ms for random. All three proposals spent 52 extra attempts over existing Rust without recovery in that profile. These observations do not justify a runtime change.

## Per-seed runner output

The first five lines give the margins reused across profiles. In each total line, the three peak vectors give retries, reserve wakeups and stores in seed order. `reserve` denotes fixed and `stagger` denotes assigned. `after_reserve` counts Workers that woke for a reserve and stored checkpoint 2.

```text
early-17 random margins [1034, 924, 810, 874, 796, 678, 784, 612, 527, 754, 893, 929]
early-43 random margins [539, 792, 647, 973, 878, 598, 964, 1010, 519, 1026, 942, 881]
early-101 random margins [699, 867, 978, 549, 1015, 719, 727, 795, 997, 717, 836, 948]
early-211 random margins [865, 747, 521, 821, 851, 635, 926, 935, 682, 877, 668, 1027]
early-509 random margins [930, 715, 668, 637, 627, 778, 816, 897, 815, 552, 781, 521]
total early go stores [12, 12, 12, 12, 11] attempts 299 reserves 0 after_reserve 0 retry/reserve/store peaks [[11, 9, 9, 11, 8], [0, 0, 0, 0, 0], [4, 3, 3, 2, 4]]
total early existing stores [11, 7, 6, 7, 7] attempts 292 reserves 0 after_reserve 0 retry/reserve/store peaks [[9, 8, 8, 10, 8], [0, 0, 0, 0, 0], [3, 3, 2, 2, 2]]
total early reserve stores [12, 12, 12, 12, 12] attempts 305 reserves 14 after_reserve 14 retry/reserve/store peaks [[9, 8, 9, 10, 7], [3, 3, 2, 4, 2], [3, 3, 3, 4, 2]]
total early stagger stores [12, 12, 12, 12, 12] attempts 313 reserves 19 after_reserve 19 retry/reserve/store peaks [[9, 8, 12, 8, 11], [1, 2, 2, 1, 2], [2, 2, 3, 1, 2]]
total early random stores [12, 12, 12, 12, 12] attempts 328 reserves 25 after_reserve 25 retry/reserve/store peaks [[12, 10, 11, 10, 9], [2, 2, 3, 4, 3], [3, 3, 3, 4, 3]]
total middle go stores [0, 0, 1, 1, 1] attempts 310 reserves 0 after_reserve 0 retry/reserve/store peaks [[9, 11, 10, 9, 9], [0, 0, 0, 0, 0], [0, 0, 1, 1, 1]]
total middle existing stores [6, 8, 6, 6, 4] attempts 306 reserves 0 after_reserve 0 retry/reserve/store peaks [[10, 9, 11, 9, 10], [0, 0, 0, 0, 0], [1, 2, 2, 2, 1]]
total middle reserve stores [11, 10, 10, 10, 11] attempts 332 reserves 29 after_reserve 22 retry/reserve/store peaks [[9, 8, 11, 11, 9], [4, 8, 8, 8, 1], [3, 6, 6, 6, 3]]
total middle stagger stores [9, 11, 11, 10, 9] attempts 346 reserves 39 after_reserve 30 retry/reserve/store peaks [[10, 9, 11, 8, 8], [3, 3, 3, 2, 3], [2, 3, 3, 3, 2]]
total middle random stores [9, 8, 10, 11, 9] attempts 343 reserves 35 after_reserve 25 retry/reserve/store peaks [[9, 9, 10, 10, 8], [4, 3, 2, 3, 3], [3, 2, 3, 3, 3]]
total late go stores [0, 0, 0, 0, 0] attempts 308 reserves 0 after_reserve 0 retry/reserve/store peaks [[10, 8, 10, 10, 10], [0, 0, 0, 0, 0], [0, 0, 0, 0, 0]]
total late existing stores [0, 0, 0, 0, 0] attempts 308 reserves 0 after_reserve 0 retry/reserve/store peaks [[9, 10, 8, 12, 9], [0, 0, 0, 0, 0], [0, 0, 0, 0, 0]]
total late reserve stores [0, 0, 0, 0, 0] attempts 360 reserves 52 after_reserve 0 retry/reserve/store peaks [[11, 10, 11, 10, 10], [11, 10, 11, 10, 10], [0, 0, 0, 0, 0]]
total late stagger stores [0, 0, 0, 0, 0] attempts 360 reserves 49 after_reserve 0 retry/reserve/store peaks [[10, 8, 9, 9, 8], [3, 3, 3, 3, 3], [0, 0, 0, 0, 0]]
total late random stores [0, 0, 0, 0, 0] attempts 360 reserves 52 after_reserve 0 retry/reserve/store peaks [[10, 7, 10, 9, 12], [4, 5, 4, 5, 4], [0, 0, 0, 0, 0]]
```
