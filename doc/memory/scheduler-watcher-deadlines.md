# WatchWorkflow recovery against its persisted deadline

Reused failed Actions runs `52176171030` (A, `612bb2c67`) and `52183503035` (B, `351ee71c0`). No new dispatch. Each row pairs a Go restart with the candidate in the same artifact. The direction describes History before and after the outage. Worker, Matching and Frontend were Go throughout.

## Clocks and limits

In both runs the offline event 19 WatchWorkflow heartbeat was later than its attempt-one start in every lane. Go `service/history/workflow/timer_sequence.go` and Rust `crates/temporal-history/src/workflow/timer_sequence.rs` use the later timestamp. The persisted deadline D is therefore heartbeat plus 65s. Event 8 belongs to the blocker. The scheduler sets a 1s initial retry interval in `go/service/worker/scheduler/workflow.go`. Both `MutableStateImpl.RetryActivity` and Rust `retry_activity` schedule from processing time plus backoff. D + 1s is a nominal reference, not a recorded queue timestamp.

For each `temporal_*-watcher.txt`, D is fields 1 + 2, W is the strict client anchor in field 3, R is the matching scheduled event's attempt-two ActivityTaskStarted timestamp in field 4, and T is target two's WorkflowExecutionStarted in field 5. The scenario checks the prior heartbeat timeout. R is the first durable evidence of a successful retry start. Neither run separately timestamps timeout processing, retry timer firing or the AddActivityTask dispatch to Matching for this watcher. R − D includes all those steps plus pickup and start recording. Subtracting the nominal second gives a combined residual, an upper bound on individual nonnegative delays if that full backoff applied. It cannot identify timer-only lateness.

## Durable intervals in milliseconds

The first two columns of measurements exclude the client anchor entirely. The paired difference is candidate R − D minus control R − D. Rounded from nanosecond fields.

| Run and artifact suffix | Go R − D | Candidate R − D | Paired difference | Go T − R | Candidate T − R | Go T − D | Candidate T − D |
|---|---:|---:|---:|---:|---:|---:|---:|
| A go-to-rust | 1999.0 | 1965.5 | −33.5 | 23.2 | 37.9 | 2022.2 | 2003.4 |
| A rust-to-go | 2002.7 | 2001.3 | −1.4 | 18.7 | 17.7 | 2021.4 | 2019.0 |
| A rust-to-rust | 1998.8 | 2002.4 | +3.6 | 26.5 | 31.1 | 2025.3 | 2033.4 |
| B go-to-rust | 2000.0 | 1859.8 | −140.3 | 22.5 | 47.7 | 2022.5 | 1907.5 |
| B rust-to-go | 1999.3 | 2002.0 | +2.8 | 24.4 | 22.5 | 2023.6 | 2024.6 |
| B rust-to-rust | 1998.4 | 1913.9 | −84.6 | 18.8 | 60.1 | 2017.2 | 1973.9 |

Grouping by **recovering History**, the residual above D + 1s was 998.4–1002.7ms for eight Go recoveries and 859.8–1002.4ms for four Rust recoveries. Rust's largest paired excess to retry start was 3.6ms. The later stage from retry start to target start was longer in all four Rust recoveries (31.1–60.1ms versus 18.8–26.5ms in their paired controls). This stage includes Go Worker and scheduler work. The largest Rust excess to target start relative to D was 8.1ms. These small samples show no consistent Rust timer delay and do not establish equivalence.

## Strict client waits in seconds

T − W = (D − W) + (R − D) + (T − R). D − W is the remaining heartbeat budget when the fixture starts looking for target two after the first completion. The result is field 6, independent of rounded arithmetic.

| Run and artifact suffix | Go D − W | Candidate D − W | Go T − W | Candidate T − W |
|---|---:|---:|---:|---:|
| A go-to-rust | 21.940 | 28.473 | 23.962 pass | **30.476 fail** |
| A rust-to-go | 25.011 | 34.059 | 27.032 pass | **36.078 fail** |
| A rust-to-rust | 25.909 | 26.742 | 27.935 pass | 28.775 pass |
| B go-to-rust | 30.284 | 26.462 | **32.306 fail** | 28.369 pass |
| B rust-to-go | 26.908 | 27.670 | 28.932 pass | 29.695 pass |
| B rust-to-rust | 24.772 | 33.506 | 26.790 pass | **35.480 fail** |

Three strict windows ended before D itself. In the fourth (A Go → Rust) only 1.527s remained after D, shorter than even the fastest observed D-to-target interval of 1.907s. All four failures stand despite eventual ordered drain. See `scheduler-blocker-transport.md` for how connection recovery and SDK gaps shift W. No extra waits, retries, deadline changes or service fixes follow from this evidence.
